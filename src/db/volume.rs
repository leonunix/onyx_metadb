use super::*;

impl Db {
    // -------- volume lifecycle ------------------------------------------

    /// Mint a new volume. Returns the freshly-assigned ordinal. Uses the
    /// same shard count as the bootstrap volume, matching the "every
    /// volume has the same shard count" invariant documented on
    /// [`Volume`].
    ///
    /// Serialisation:
    /// - `drop_gate.write()` — blocks new `commit_ops` callers and waits
    ///   for in-flight commits to finish so our subsequent WAL submit +
    ///   `commit_cvar` wait cannot deadlock behind an LSN assigned to a
    ///   commit that hasn't reached apply yet.
    /// - **Forced BFG sync** — kept for consistency with the other
    ///   lifecycle ops, so future maintainers do not have to reason
    ///   about a mixed model. `create_volume` itself does not perform
    ///   any whole-page rc RMW, so the sync is not strictly required
    ///   for correctness.
    /// - `apply_gate.write()` — taken AFTER the forced sync. Serialises
    ///   the WAL submit + apply against
    ///   [`Db::run_sync_cycle_body`]'s manifest-commit window.
    ///
    /// Crash semantics:
    /// - Before WAL fsync: no effect observable.
    /// - After WAL fsync, before/during apply: recovery re-applies the
    ///   `CreateVolume` record. The in-memory `volumes.contains_key(ord)`
    ///   guard plus deterministic page allocation make replay idempotent.
    ///
    /// No manifest commit happens inside this function; the next natural
    /// [`flush`](Self::flush) captures the new volumes table.
    pub fn create_volume(&self) -> Result<VolumeOrdinal> {
        self.with_journal_room(|| self.create_volume_gated())
    }

    fn create_volume_gated(&self) -> Result<VolumeOrdinal> {
        let _drop_guard = self.drop_gate.write();
        // Forced sync mirrors the other lifecycle ops. Not strictly
        // required (no whole-page rc RMW happens here) but kept so the
        // lifecycle API has a uniform shape.
        self.flush_with_gate(crate::metrics::FlushKind::Forced)?;
        // gate-shrink: record this lifecycle op's WAL LSN into
        // `slot_max_lsn(open_bfg)` so `run_sync_cycle_body`'s
        // `wal_checkpoint = slot_max_lsn(bfg)` watermark reflects it.
        // Must be entered AFTER `flush_with_gate(Forced)` returns —
        // that call rolls the current Open BFG; entering before would
        // race `roll_to_quiescing` waiting for `inflight == 0`.
        let _bfg_guard = self.bfg.enter();
        let _apply_guard = self.apply_gate.write();

        let (ord, shard_count) = {
            let mstate = self.manifest_state.lock();
            if (mstate.manifest.volumes.len() as u32) >= self.max_volumes {
                return Err(MetaDbError::InvalidArgument(format!(
                    "max_volumes ({}) reached",
                    self.max_volumes,
                )));
            }
            let ord = mstate.manifest.next_volume_ord;
            let shard_count = self.volume_zero().shards.len() as u32;
            // Probe encode: adding a volume shrinks the per-page snapshot
            // budget. If the existing snapshot table no longer fits once
            // we grow `volumes`, reject now — otherwise the overflow
            // would surface at the next flush / snapshot commit with no
            // way to roll back the intervening WAL ops. Matches the
            // probe `take_snapshot` runs before its own irreversible
            // side effects.
            let mut probe = mstate.manifest.clone();
            // Probe durable_seq matches the probe manifest's
            // checkpoint_lsn so the v11 `min(durable_seq[]) ==
            // checkpoint_lsn` invariant fires only on the real
            // capacity miss (the size check above), not on a
            // synthetic per-shard mismatch the probe itself created.
            let probe_lsn = probe.checkpoint_lsn;
            probe.volumes.push(VolumeEntry {
                ord,
                shard_count,
                l2p_shard_roots: vec![crate::types::NULL_PAGE; shard_count as usize]
                    .into_boxed_slice(),
                l2p_shard_durable_seq: vec![probe_lsn; shard_count as usize].into_boxed_slice(),
                created_lsn: 0,
                flags: 0,
                dead_list_head_pid: crate::types::NULL_PAGE,
                dead_list_tail_pid: crate::types::NULL_PAGE,
                parent_vol_ord: None,
                branched_at_lsn: 0,
                source_snapshot: None,
                promotion_cursor: None,
                page_dead_list_head_pid: crate::types::NULL_PAGE,
                page_dead_list_tail_pid: crate::types::NULL_PAGE,
                page_live_list_head_pid: crate::types::NULL_PAGE,
                page_live_list_tail_pid: crate::types::NULL_PAGE,
                promoted_log_head_pid: crate::types::NULL_PAGE,
                promoted_log_tail_pid: crate::types::NULL_PAGE,
            });
            probe.check_encodable()?;
            (ord, shard_count)
        };

        let lifecycle_op = crate::lifecycle_log::LifecycleOp::CreateVolume { ord, shard_count };
        let slot = self.submit_lifecycle_op(&lifecycle_op, _bfg_guard.bfg())?;
        let lsn = slot.lsn();
        _bfg_guard.record_lsn(lsn);
        self.faults.inject(FaultPoint::CommitPostWalBeforeApply)?;

        // Under our two write gates no other commit is between submit
        // and apply, so last_applied_lsn + 1 == lsn already. The cvar
        // wait keeps the pattern symmetric with `clone_volume`.
        self.wait_for_global_apply_turn(lsn)?;

        let (shards, roots) = apply_create_volume(
            &self.page_store,
            &self.page_cache,
            shard_count,
            self.metrics.clone(),
            self.l2p_buffer_enabled,
            lsn,
        )?;
        self.faults
            .inject(FaultPoint::CommitPostApplyBeforeLsnBump)?;

        {
            let mut volumes_map = self.volumes.write();
            if volumes_map.contains_key(&ord) {
                return Err(MetaDbError::Corruption(format!(
                    "create_volume: ord {ord} already present"
                )));
            }
            volumes_map.insert(ord, Arc::new(Volume::new(ord, shards, lsn)));
        }

        // Window exposed to fault-injection tests: WAL record is durable
        // + the in-memory volumes map is populated, but the manifest's
        // volumes table hasn't been extended. A crash here is recovered
        // on reopen via the CreateVolume replay arm.
        self.faults
            .inject(FaultPoint::CreateVolumePostWalBeforeManifest)?;

        {
            let mut mstate = self.manifest_state.lock();
            let durable_seqs = vec![lsn; shard_count as usize].into_boxed_slice();
            mstate.manifest.volumes.push(VolumeEntry {
                ord,
                shard_count,
                l2p_shard_roots: roots,
                // Fresh volume: every L2P shard is durable at the
                // CreateVolume LSN (manifest commit is about to make
                // it so). Subsequent flushes will advance these.
                l2p_shard_durable_seq: durable_seqs,
                created_lsn: lsn,
                flags: 0,
                dead_list_head_pid: crate::types::NULL_PAGE,
                dead_list_tail_pid: crate::types::NULL_PAGE,
                // Top-level volume: no parent lineage and no in-flight
                // promotion walker. `clone_volume` is the only path that
                // sets `parent_vol_ord` / `branched_at_lsn` / arms the
                // walker.
                parent_vol_ord: None,
                branched_at_lsn: 0,
                source_snapshot: None,
                promotion_cursor: None,
                page_dead_list_head_pid: crate::types::NULL_PAGE,
                page_dead_list_tail_pid: crate::types::NULL_PAGE,
                page_live_list_head_pid: crate::types::NULL_PAGE,
                page_live_list_tail_pid: crate::types::NULL_PAGE,
                promoted_log_head_pid: crate::types::NULL_PAGE,
                promoted_log_tail_pid: crate::types::NULL_PAGE,
            });
            mstate.manifest.next_volume_ord = ord
                .checked_add(1)
                .ok_or_else(|| MetaDbError::Corruption("volume ord overflow".into()))?;
        }

        slot.finish()?;

        Ok(ord)
    }

    /// VDO-style writable clone of snapshot `src_snap_id`. The new volume's
    /// initial state mirrors the snapshot: each shard's root points at the
    /// corresponding source root, page-store refcount bumped by one so
    /// subsequent COW writes on either side copy pages instead of
    /// clobbering shared state. Returns the freshly-assigned ordinal.
    ///
    /// The source snapshot must still be alive at call time —
    /// [`drop_snapshot`](Self::drop_snapshot) after the clone is fine
    /// (a drop leaves alone what another tree holds), but dropping
    /// before the clone leaves no valid `src_shard_roots` to inline into
    /// the WAL record.
    ///
    /// Serialisation mirrors [`create_volume`](Self::create_volume):
    /// - `drop_gate.write()` — waits for all in-flight commits to finish
    ///   so our LSN sits right after `last_applied_lsn`.
    /// - `apply_gate.write()` — serialises the WAL submit + apply against
    ///   [`Db::run_sync_cycle_body`]'s manifest-commit window.
    ///
    /// The forced BFG sync that used to run at entry is gone. Its sole job was
    /// to drain in-flight flush IO so a whole-page rc RMW could not be clobbered
    /// by a concurrent whole-page flush write. BFG deleted per-L2P-page refcounting entirely:
    /// the clone no longer touches any page-rc, and the source pages it
    /// shares are never modified by the clone op — there is nothing left to
    /// clobber. Removing the forced sync stops every clone from driving +
    /// waiting on a full sync cycle while holding `drop_gate.write` (the
    /// snapshot-scaling barrier). Crash durability is unchanged: the
    /// `CloneVolume` WAL record replays the clone-shard build, and the next
    /// natural flush commits the manifest.
    ///
    /// Crash semantics:
    /// - Before WAL fsync: no effect observable.
    /// - After WAL fsync, before/during apply: recovery replays the op.
    ///   The incref half is idempotent via `page.generation >= lsn`; the
    ///   volume-map insertion short-circuits on `volumes.contains_key(new_ord)`.
    ///
    /// No manifest commit happens inside this function; the next natural
    /// [`flush`](Self::flush) — or, on crash, the post-replay commit in
    /// [`open`](Self::open) — captures the new volumes table.
    pub fn clone_volume(&self, src_snap_id: SnapshotId) -> Result<VolumeOrdinal> {
        let _op_guard = self.lifecycle_op_lock.lock();
        self.with_journal_room(|| self.clone_volume_gated(src_snap_id))
    }

    fn clone_volume_gated(&self, src_snap_id: SnapshotId) -> Result<VolumeOrdinal> {
        let _drop_guard = self.drop_gate.write();
        // No forced BFG sync here. The page-rc incref is now a `stage` into the
        // array (clobber-free), so the
        // sync-drain barrier is unnecessary. `bfg.enter()` pins the
        // current Open BFG; `BfgStateMachine`'s `closing_open` flag makes
        // it wait out (not race) a concurrent background roll, so it is
        // safe to enter without first rolling the BFG ourselves.
        //
        // gate-shrink: `_bfg_guard.record_lsn(lsn)` (below)
        // records this lifecycle op's WAL LSN into `slot_max_lsn(open_bfg)`
        // so `run_sync_cycle_body`'s `wal_checkpoint = slot_max_lsn(bfg)`
        // watermark reflects it and the WAL segment is eventually pruned.
        let _bfg_guard = self.bfg.enter();
        let _apply_guard = self.apply_gate.write();

        // Resolve the snapshot entry + allocate the new ord under the
        // manifest mutex so two concurrent clones can't hand out the
        // same ordinal.
        let (src_ord, src_shard_roots, new_ord, branched_at_lsn) = {
            let mstate = self.manifest_state.lock();
            let entry = mstate.manifest.readable_snapshot(src_snap_id)?;
            if (mstate.manifest.volumes.len() as u32) >= self.max_volumes {
                return Err(MetaDbError::InvalidArgument(format!(
                    "max_volumes ({}) reached",
                    self.max_volumes,
                )));
            }
            let new_ord = mstate.manifest.next_volume_ord;
            let shard_count = entry.l2p_shard_roots.len();
            // Probe encode: same rationale as `create_volume` — growing
            // the volume table can squeeze the snapshot table out of
            // capacity, so reject before any irreversible WAL submit /
            // page refcount bump.
            let mut probe = mstate.manifest.clone();
            // Same probe-vs-real-encode rationale as `create_volume`:
            // stamp probe durable_seq to the probe's checkpoint_lsn
            // so the invariant guards the snapshot-table capacity
            // check rather than a synthetic mismatch.
            let probe_lsn = probe.checkpoint_lsn;
            probe.volumes.push(VolumeEntry {
                ord: new_ord,
                shard_count: shard_count as u32,
                l2p_shard_roots: vec![crate::types::NULL_PAGE; shard_count].into_boxed_slice(),
                l2p_shard_durable_seq: vec![probe_lsn; shard_count].into_boxed_slice(),
                created_lsn: 0,
                // v19: sticky clone-lineage flag — this volume is a clone, so
                // it owns a per-clone page-livelist. Set in the probe too so
                // the capacity check sizes the real (flagged) row (cosmetic —
                // the flag does not change the row width, but keep it honest).
                flags: crate::manifest::VOLUME_FLAG_CLONE_LINEAGE,
                dead_list_head_pid: crate::types::NULL_PAGE,
                dead_list_tail_pid: crate::types::NULL_PAGE,
                parent_vol_ord: Some(entry.vol_ord),
                branched_at_lsn: entry.created_lsn,
                source_snapshot: Some(entry.id),
                promotion_cursor: None,
                page_dead_list_head_pid: crate::types::NULL_PAGE,
                page_dead_list_tail_pid: crate::types::NULL_PAGE,
                page_live_list_head_pid: crate::types::NULL_PAGE,
                page_live_list_tail_pid: crate::types::NULL_PAGE,
                promoted_log_head_pid: crate::types::NULL_PAGE,
                promoted_log_tail_pid: crate::types::NULL_PAGE,
            });
            probe.check_encodable()?;
            (
                entry.vol_ord,
                entry.l2p_shard_roots.to_vec(),
                new_ord,
                entry.created_lsn,
            )
        };

        let lifecycle_op = crate::lifecycle_log::LifecycleOp::CloneVolume {
            src_ord,
            new_ord,
            src_snap_id,
            src_shard_roots: src_shard_roots.clone(),
        };
        let slot = self.submit_lifecycle_op(&lifecycle_op, _bfg_guard.bfg())?;
        let lsn = slot.lsn();
        _bfg_guard.record_lsn(lsn);
        self.faults.inject(FaultPoint::CommitPostWalBeforeApply)?;

        // Under our two write gates no other commit sits between submit
        // and apply; the cvar wait is defensive and matches
        // `create_volume`.
        self.wait_for_global_apply_turn(lsn)?;

        // BFG: per-L2P-page refcounting is deleted, so the clone no
        // longer increfs the source shard roots' page-rc. The source pages are
        // not modified by the clone op (the clone just opens fresh `PagedL2p`s
        // pointing at the shared source roots, and COWs down on first write), so
        // there is no stale-byte hazard and no cache invalidation to perform.
        self.faults
            .inject(FaultPoint::CommitPostApplyBeforeLsnBump)?;

        let (shards, actual_roots) = build_clone_volume_shards(
            &src_shard_roots,
            &self.page_store,
            &self.page_cache,
            lsn,
            self.metrics.clone(),
            self.l2p_buffer_enabled,
        )?;
        let shard_count = shards.len() as u32;

        {
            let mut volumes_map = self.volumes.write();
            if volumes_map.contains_key(&new_ord) {
                return Err(MetaDbError::Corruption(format!(
                    "clone_volume: ord {new_ord} already present"
                )));
            }
            // Use `Volume::with_lineage` so the in-memory volume carries
            // `parent_vol_ord` / `branched_at_lsn` straight away. The
            // next `flush` reads these back through
            // `refresh_manifest_entries`; if we left them at the
            // `Volume::new` defaults they would overwrite the manifest
            // commit's correctly-set lineage trio on the very next
            // checkpoint.
            // Before anything can write to either volume again: from here on the
            // source must not reuse a page the clone reads.
            if let Some(source) = volumes_map.get(&src_ord) {
                source.mark_clone_source();
            }
            volumes_map.insert(
                new_ord,
                Arc::new(Volume::with_lineage(
                    new_ord,
                    shards,
                    lsn,
                    crate::manifest::VOLUME_FLAG_CLONE_LINEAGE,
                    crate::types::NULL_PAGE,
                    crate::types::NULL_PAGE,
                    Some(src_ord),
                    branched_at_lsn,
                    Some(src_snap_id),
                    None,
                    crate::types::NULL_PAGE,
                    crate::types::NULL_PAGE,
                    crate::types::NULL_PAGE,
                    crate::types::NULL_PAGE,
                    // v20 promoted-PBA log anchors (NULL until a promotion
                    // walker emits — fresh clone has none).
                    crate::types::NULL_PAGE,
                    crate::types::NULL_PAGE,
                    Some(branched_at_lsn),
                )),
            );
        }

        {
            let mut mstate = self.manifest_state.lock();
            let durable_seqs = vec![lsn; shard_count as usize].into_boxed_slice();
            for source in mstate.manifest.volumes.iter_mut().filter(|v| v.ord == src_ord) {
                source.flags |= crate::manifest::VOLUME_FLAG_CLONE_SOURCE;
            }
            mstate.manifest.volumes.push(VolumeEntry {
                ord: new_ord,
                shard_count,
                l2p_shard_roots: actual_roots,
                // CloneVolume creates a fresh per-volume L2P at the
                // CloneVolume LSN; the manifest commit makes that
                // durable. Future flushes advance per-shard.
                l2p_shard_durable_seq: durable_seqs,
                created_lsn: lsn,
                // v19: sticky clone-lineage flag (BFG). Never
                // cleared by promotion, so the per-clone page-livelist keeps
                // recording for promoted ex-clones too.
                flags: crate::manifest::VOLUME_FLAG_CLONE_LINEAGE,
                // Clones start with an empty dead-list. The parent's
                // chain still correctly describes the parent's overwrite
                // history; the clone's L2P starts fresh so its first
                // overwrite is recorded against its own chain (not the
                // parent's).
                dead_list_head_pid: crate::types::NULL_PAGE,
                dead_list_tail_pid: crate::types::NULL_PAGE,
                // lineage tracking. `parent_vol_ord` + `branched_at_lsn`
                // mark this volume as a clone whose Lineage GC must consult the
                // parent (cross-volume snap_pin: lineage pinning). `promotion_cursor`
                // stays `None` until promotion walker arms the background walker that
                // increfs the global rc for each shared PBA, which is what
                // ultimately lets the parent be dropped independently.
                parent_vol_ord: Some(src_ord),
                branched_at_lsn,
                source_snapshot: Some(src_snap_id),
                promotion_cursor: None,
                page_dead_list_head_pid: crate::types::NULL_PAGE,
                page_dead_list_tail_pid: crate::types::NULL_PAGE,
                page_live_list_head_pid: crate::types::NULL_PAGE,
                page_live_list_tail_pid: crate::types::NULL_PAGE,
                promoted_log_head_pid: crate::types::NULL_PAGE,
                promoted_log_tail_pid: crate::types::NULL_PAGE,
            });
            mstate.manifest.next_volume_ord = new_ord
                .checked_add(1)
                .ok_or_else(|| MetaDbError::Corruption("volume ord overflow".into()))?;
            self.recompute_snap_info(&mstate.manifest, new_ord);
        }

        slot.finish()?;

        Ok(new_ord)
    }

    /// Sorted list of live volume ordinals.
    pub fn volumes(&self) -> Vec<VolumeOrdinal> {
        let mut ords: Vec<VolumeOrdinal> = self.volumes.read().keys().copied().collect();
        ords.sort_unstable();
        ords
    }

    /// Sorted snapshot of the volume set. Callers clone the `Arc<Volume>`s
    /// out so shard mutexes can be acquired without the `volumes` read
    /// guard lingering, and sorting by ordinal gives every caller the same
    /// lock order when they grab shard mutexes from multiple volumes.
    pub(super) fn volumes_snapshot(&self) -> Vec<Arc<Volume>> {
        let mut vols: Vec<Arc<Volume>> = self.volumes.read().values().cloned().collect();
        vols.sort_by_key(|v| v.ord);
        vols
    }

    /// Clone out the bootstrap volume. Panics if it is missing — it is
    /// inserted at create / open time and buffer-backed journal never removes it.
    pub(super) fn volume_zero(&self) -> Arc<Volume> {
        self.volumes
            .read()
            .get(&BOOTSTRAP_VOLUME_ORD)
            .expect("bootstrap volume must always exist")
            .clone()
    }

    /// Look up volume `vol_ord` and clone its `Arc<Volume>` out of the
    /// map. Unknown ordinals surface as `InvalidArgument` — commit 6's
    /// apply path reports missing volumes as `Corruption` when they
    /// come off the WAL, but the public read/write API treats them as a
    /// caller error.
    pub(super) fn volume(&self, vol_ord: VolumeOrdinal) -> Result<Arc<Volume>> {
        self.volumes
            .read()
            .get(&vol_ord)
            .cloned()
            .ok_or_else(|| MetaDbError::InvalidArgument(format!("unknown volume ord {vol_ord}")))
    }

    /// Read-side: cloned snapshot info for `vol`. Empty Vec when no
    /// snap is live on the volume. RangeDelete is PBA
    /// rc-neutral, so it does not consult this cache for refcount work.
    pub(super) fn snap_info_for_vol(&self, vol: VolumeOrdinal) -> Vec<SnapInfo> {
        self.snap_info_cache
            .lock()
            .get(&vol)
            .cloned()
            .unwrap_or_default()
    }

    /// Youngest live snapshot's `created_lsn` for `vol`, or `None` when the
    /// volume has no live snapshot. This is the birth threshold for the COW kill
    /// decision: a page reachable from the head with
    /// `birth_lsn <= youngest_snap` is still pinned by that snapshot.
    /// `Some(0)` (a snapshot taken before the first op on the bootstrap
    /// volume) is distinct from `None` (no snapshot) — the former still
    /// pins genesis pages born at lsn 0.
    pub(crate) fn youngest_snap(&self, vol: VolumeOrdinal) -> Option<Lsn> {
        self.snap_info_cache
            .lock()
            .get(&vol)
            .and_then(|infos| infos.iter().filter(|s| s.own).map(|s| s.created_lsn).max())
    }

    /// v21 (snapshot watermark): the live snapshots' `capture_watermark`s for `vol`, the
    /// operand of the birth COW-kill (`tree.set_snapshot_wms`). The fold path
    /// passes this in; the COW-kill filters it per dying-page lsn
    /// (`youngest_snap_below`). Empty when the volume has no live snapshot.
    pub(crate) fn snapshot_wms(&self, vol: VolumeOrdinal) -> Vec<Lsn> {
        self.snap_info_cache
            .lock()
            .get(&vol)
            .map(|infos| super::apply::snapshot_wms_of(infos))
            .unwrap_or_default()
    }

    /// v21 (BFG): the page-rc-INDEPENDENT pinner-LSN set
    /// for `vol`'s CLONE COW-kill (`tree.set_clone_cow_pinners`). Empty for a
    /// non-clone (it never reads this — its COW-kill uses `snapshot_wms`). For a
    /// clone C with `B_C = branched_at_lsn`:
    ///
    /// ```text
    /// {B_C} ∪ {capture_watermark(S) : S a live snapshot of C}
    ///       ∪ {branched_at_lsn(V) : V another clone-lineage volume, branched_at_lsn(V) > B_C}
    /// ```
    ///
    /// * `{B_C}` pins origin pages (`birth <= B_C`, shared with the parent / an
    ///   ancestor snapshot).
    /// * C's own snapshot watermarks (reused from `snapshot_wms`) pin pages C
    ///   captured.
    /// * the descendant branch points pin born>B_C pages a surviving descendant
    ///   clone still references. We use the CONSERVATIVE superset "all other
    ///   clone-lineage volumes that branched after B_C" rather than
    ///   `parent_vol_ord == Some(C)`, because a PROMOTED ex-descendant has its
    ///   `parent_vol_ord` cleared and can no longer be identified as C's
    ///   descendant — yet it still shares C's pages (promotion bumps only global
    ///   PBA rc, never restructures the page tree). Missing it is the descendant-share
    ///   premature-free case. Every true descendant `V` has
    ///   `branched_at_lsn(V) = (a snapshot in C's lineage).created_lsn > B_C`, and
    ///   `branched_at_lsn(V) >= birth(P)` for every C-page P that V shares, so the
    ///   set is a complete superset; including unrelated clones only over-pins
    ///   (benign). Scanned from the in-memory `self.volumes` (carries
    ///   `branched_at_lsn` + the sticky CLONE_LINEAGE flag) so no `manifest_state`
    ///   lock is taken inside the fold.
    pub(crate) fn clone_cow_pinners(&self, vol: VolumeOrdinal) -> Vec<Lsn> {
        // Compute the clone's own snapshot watermarks FIRST (takes
        // `snap_info_cache`), then take `volumes.read()` for `B_C` + descendant
        // branch points — the two locks are never held simultaneously.
        let own_snap_wms = self.snapshot_wms(vol);
        let volumes = self.volumes.read();
        clone_cow_pinners_from(&volumes, vol, own_snap_wms)
    }

    /// Recompute the cache entry for `vol` from `manifest.snapshots`. The
    /// caller holds the manifest lock.
    pub(super) fn recompute_snap_info(&self, manifest: &Manifest, vol: VolumeOrdinal) {
        let source = self
            .volume(vol)
            .ok()
            .and_then(|volume| self.refcount_source(&volume));
        let infos = SnapInfo::of_volume(&manifest.snapshots, vol, source);
        let mut cache = self.snap_info_cache.lock();
        if infos.is_empty() {
            cache.remove(&vol);
        } else {
            cache.insert(vol, infos);
        }
    }

    /// Commits dispatched from now on no longer find mappings below `lba` pinned
    /// by snapshot `id` of volume `vol`. The manifest follows.
    pub(super) fn unpin_below(&self, vol: VolumeOrdinal, id: SnapshotId, lba: Lba) {
        let mut cache = self.snap_info_cache.lock();
        for info in cache.get_mut(&vol).into_iter().flatten().filter(|info| info.id == id) {
            info.released_below = info.released_below.max(lba);
        }
    }

    /// Bulk-rebuild the cache from the current manifest. Used at open /
    /// recovery and after batched lifecycle replay.
    pub(super) fn recompute_all_snap_infos(&self) {
        self.snap_info_cache.lock().clear();
        let mstate = self.manifest_state.lock();
        for vol in self.volumes() {
            self.recompute_snap_info(&mstate.manifest, vol);
        }
    }

    /// The source snapshot as far as refcounts are concerned: only
    /// authoritative ones count mappings, so only they have to leave inherited
    /// mappings to the snapshot.
    fn refcount_source(&self, volume: &Volume) -> Option<SnapshotId> {
        self.rc_authoritative_reclaim
            .then(|| volume.source_snapshot())
            .flatten()
    }

    /// Drop the cache entry for `vol` (used by `drop_volume`).
    pub(super) fn forget_snap_info(&self, vol: VolumeOrdinal) {
        self.snap_info_cache.lock().remove(&vol);
    }

    pub(super) fn refcount_shard_for(&self, pba: Pba) -> usize {
        crate::db::apply::shard_for_key(&self.refcount_shards, pba)
    }

    pub(super) fn refcount_routing(&self) -> crate::refcount::RefcountRouting {
        crate::db::apply::refcount_routing(&self.refcount_shards)
    }

    /// Public L2P-shard routing for clients (onyx) that want to
    /// pre-bucket commit batches per L2P shard before issuing the
    /// metadb call. Mirrors `shard_for_key_l2p(&volume.shards, lba)`
    /// from `apply.rs:332` but uses `refcount_shards.len()` as the
    /// modulus — L2P shards and refcount shards both come from
    /// `Config::shards_per_partition`, so their counts are equal for
    /// every volume in this partition (the bootstrap volume and every
    /// volume created via `CreateVolume`).
    ///
    /// The hash math (xxh3_64 of `lba >> LEAF_SHIFT`) MUST stay in
    /// lockstep with `shard_for_key_l2p` and the dispatch planner —
    /// divergence between client-side bucketing and apply-side routing
    /// would cause sub-commits to claim L2P shards they don't actually
    /// touch (and miss the ones they do), breaking the dispatch
    /// footprint invariant. Tested by
    /// `l2p_shard_for_matches_shard_for_key_l2p` in
    /// `commit/tests.rs`.
    pub fn l2p_shard_for(&self, lba: Lba) -> usize {
        debug_assert!(!self.refcount_shards.is_empty());
        let leaf_idx = lba >> crate::paged::format::LEAF_SHIFT;
        (xxh3_64(&leaf_idx.to_be_bytes()) as usize) % self.refcount_shards.len()
    }

    /// Stamp the dedup heads into `manifest`. No IO: the dedup index changes
    /// on disk only through a sync cycle's COW checkpoint, which passes its
    /// own new roots as `heads = Some((new_root, old_root))`; every other
    /// commit (lifecycle ops, resize phase commits) re-stamps the heads of
    /// the last published state (`None`), which is the in-memory state
    /// whenever no checkpoint is in flight — the dedup writer lock or a
    /// forced sync guarantees that for those callers.
    pub(super) fn prepare_dedup_manifest_update(
        &self,
        manifest: &mut Manifest,
        generation: Lsn,
        heads: Option<(PageId, PageId)>,
    ) -> Result<DedupManifestUpdate> {
        let _ = generation;
        let (new_head, old_head) = heads.unwrap_or_else(|| {
            (
                self.dedup_index.meta_page_id(),
                self.dedup_index
                    .old_meta_page_id()
                    .unwrap_or(crate::types::NULL_PAGE),
            )
        });
        manifest.dedup_index_shard_heads =
            vec![vec![new_head].into_boxed_slice()].into_boxed_slice();
        // v25: persist the online-resize phase. A non-NULL old head ⇒
        // Growing; NULL ⇒ Single. Every manifest commit records the current
        // phase, so a crash recovers exactly Single(old) / Growing(new+old) /
        // Single(new).
        manifest.dedup_migration_old_head = old_head;
        Ok(DedupManifestUpdate {
            old_dedup_heads: Vec::new(),
        })
    }

    pub(super) fn finish_dedup_manifest_update(
        &self,
        update: DedupManifestUpdate,
        _generation: Lsn,
    ) -> Result<()> {
        // Cuckoo dedup_index: nothing to reclaim — the meta page id
        // is stable across opens and data pages are owned inline.
        let _ = update.old_dedup_heads;
        Ok(())
    }

    // ---- online dedup-index modulus resize (driven by the onyx scanner) ----
    //
    // These fire the incremental two-table migration. `begin` / `finish` mutate
    // the `DedupIndex` phase under `apply_gate.write()` (no in-flight apply
    // during the table swap) and make the transition durable via a
    // dedup-phase-only manifest commit (same standalone-commit discipline as the
    // volume-lifecycle ops). `migrate_step` runs under `apply_gate.read()`
    // concurrently with the front end. The Single→Growing→Single manifest states
    // are the only durable resize state, so a crash recovers exactly one of
    // them; `open_growing` resumes an interrupted migration idempotently.

    /// Commit a manifest that differs from the last only in the dedup-index
    /// heads + migration phase. Everything else (volume roots, refcount roots,
    /// `checkpoint_lsn`, replay watermarks) is carried forward unchanged. Caller
    /// holds the dedup writer lock and `apply_gate.write()`.
    fn commit_dedup_phase_manifest(&self) -> Result<()> {
        let mut mstate = self.manifest_state.lock();
        let update = self.prepare_dedup_manifest_update(&mut mstate.manifest, 0, None)?;
        let mut manifest = mstate.manifest.clone();
        mstate.store.commit(&mut manifest)?;
        mstate.manifest = manifest;
        drop(mstate);
        self.finish_dedup_manifest_update(update, 0)
    }

    /// Enter the Growing phase: allocate a `target_bucket_count`-bucket table,
    /// demote the current one to OLD, and persist the transition. Idempotent —
    /// a no-op if a resize is already in progress. `target_bucket_count` must
    /// exceed the current modulus (else `DedupIndex::begin_grow` errors).
    pub fn dedup_resize_begin(&self, target_bucket_count: u64) -> Result<()> {
        {
            // Lock order: dedup writer lock, then the apply gate (the sync
            // cycle holds the former across its manifest gate window).
            let dedup = self.dedup_index.ckpt_lock();
            let _apply = self.apply_gate.write();
            if self.dedup_index.is_growing() {
                return Ok(());
            }
            let (s1, s2) = self.dedup_index.current_seeds();
            // Fast under the gate: allocate the empty NEW table, demote current
            // to OLD, flip the phase, persist Growing. `begin_grow` deliberately
            // does NOT walk OLD to reseed L0 here (that walk is what froze
            // commits for seconds on a large table); the retained pre-grow
            // sketch keeps reads correct in the meantime.
            self.dedup_index
                .begin_grow(&dedup, target_bucket_count, s1, s2)?;
            self.commit_dedup_phase_manifest()?;
        }
        // OFF the apply gate: rebuild a NEW-capacity L0 from the OLD ∪ NEW union
        // to restore a low false-positive rate. Runs concurrently with commits
        // (no gate held), so a large table no longer stalls the front end. A
        // crash here is harmless — reopen resumes Growing and rebuilds L0 in
        // `open_growing`.
        self.dedup_index.reseed_l0_after_grow()
    }

    /// Copy up to `max_pages` OLD pages (from `start_page`, wrapping) into NEW.
    /// Returns progress + the resume cursor + `wrapped` (a full pass completed →
    /// the caller may call [`Self::dedup_resize_finish`]). No-op (`growing =
    /// false`) when not resizing. Takes the dedup writer lock, so bound
    /// `max_pages` to keep a concurrent checkpoint drain from waiting long.
    pub fn dedup_migrate_step(
        &self,
        start_page: usize,
        max_pages: usize,
    ) -> Result<crate::dedup::MigrateStepStats> {
        let lsn = self.last_applied_lsn_best_effort();
        self.dedup_index.migrate_step(start_page, max_pages, lsn)
    }

    /// Complete the resize: drop OLD, persist the Single-phase manifest durably,
    /// then free OLD's now-unreferenced pages. No-op when not resizing. The page
    /// free is epoch-deferred (bytes stay valid until no reader could walk them),
    /// so a lagging `migrate_step` reader is safe; and it happens only AFTER the
    /// Single manifest is durable, so a crash before the free reclaims the pages
    /// on the next open instead of orphaning a still-referenced OLD table.
    pub fn dedup_resize_finish(&self) -> Result<()> {
        if !self.dedup_index.is_growing() {
            return Ok(());
        }
        // The walker's copies join NEW's map only at a checkpoint; publish
        // them before dropping OLD (`finish_swap` refuses otherwise).
        self.flush()?;
        let freed = {
            let dedup = self.dedup_index.ckpt_lock();
            let _apply = self.apply_gate.write();
            if !self.dedup_index.is_growing() {
                return Ok(());
            }
            let freed = self.dedup_index.finish_swap(&dedup)?;
            self.commit_dedup_phase_manifest()?;
            freed
        };
        if !freed.is_empty() {
            let generation = self.last_applied_lsn_best_effort();
            for pid in &freed {
                self.page_cache.invalidate(*pid);
            }
            if let Err(err) = self.page_store.free_many(&freed, generation) {
                tracing::warn!(
                    freed = freed.len(),
                    error = %err,
                    "dedup resize: failed to free OLD cuckoo pages (reclaimed on next open)"
                );
            }
        }
        Ok(())
    }

    /// Online-resize status for `onyx status` / the scanner's grow trigger.
    pub fn dedup_migration_status(&self) -> crate::dedup::DedupMigrationStatus {
        self.dedup_index.migration_status()
    }

    pub(super) fn current_generation(&self) -> Lsn {
        let volumes = self.volumes_snapshot();
        let l2p = lock_all_l2p_shards_for(&volumes);
        max_generation_from_two_groups(&l2p, &self.refcount_shards)
    }

    pub(super) fn collect_range_for_roots(
        &self,
        vol_ord: VolumeOrdinal,
        roots: &[PageId],
        range: OwnedRange,
    ) -> Result<DbRangeIter> {
        let volume = self.volume(vol_ord)?;
        if roots.len() != volume.shards.len() {
            return Err(MetaDbError::Corruption(format!(
                "snapshot root count {} does not match shard count {} for volume {vol_ord}",
                roots.len(),
                volume.shards.len(),
            )));
        }
        let mut items = Vec::new();
        for (root, shard) in roots.iter().copied().zip(&volume.shards) {
            let mut tree = shard.tree.write();
            items.extend(
                tree.range_at(root, range.clone())?
                    .collect::<Result<Vec<_>>>()?,
            );
        }
        items.sort_unstable_by_key(|(k, _)| *k);
        Ok(DbRangeIter::new(items))
    }

    pub(super) fn diff_roots(
        &self,
        vol_ord: VolumeOrdinal,
        a: &[PageId],
        b: &[PageId],
    ) -> Result<Vec<DiffEntry>> {
        let volume = self.volume(vol_ord)?;
        if a.len() != volume.shards.len() || b.len() != volume.shards.len() {
            return Err(MetaDbError::Corruption(format!(
                "diff root counts ({}, {}) do not match shard count {} for volume {vol_ord}",
                a.len(),
                b.len(),
                volume.shards.len(),
            )));
        }
        let mut out = Vec::new();
        for ((a_root, b_root), shard) in
            a.iter().copied().zip(b.iter().copied()).zip(&volume.shards)
        {
            let mut tree = shard.tree.write();
            out.extend(tree.diff_subtrees(a_root, b_root)?);
        }
        out.sort_unstable_by_key(DiffEntry::key);
        Ok(out)
    }
}

/// Build the clone COW-kill clone COW-kill pinner-LSN set from a borrowed volume map plus
/// the clone's own snapshot watermarks (`own_snap_wms`). Free helper so both
/// [`Db::clone_cow_pinners`] (locks `self.volumes`) and `apply_op_bare` (already
/// holds a `&HashMap`) share one definition without a double `volumes.read()`.
/// Returns empty for a non-clone — its COW-kill never reads this set. See
/// [`Db::clone_cow_pinners`] for the completeness argument. `own_snap_wms` is
/// consumed and extended (no extra allocation).
pub(in crate::db) fn clone_cow_pinners_from(
    volumes: &HashMap<VolumeOrdinal, Arc<Volume>>,
    vol: VolumeOrdinal,
    mut own_snap_wms: Vec<Lsn>,
) -> Vec<Lsn> {
    use std::sync::atomic::Ordering;
    let Some(target) = volumes.get(&vol) else {
        return Vec::new();
    };
    if target.flags.load(Ordering::Relaxed) & crate::manifest::VOLUME_FLAG_CLONE_LINEAGE != 0 {
        // CLONE arm (clone COW-kill): `{B_C} ∪ own-snap watermarks ∪ {descendant branch
        // points > B_C}`.
        let b_c = target.branched_at_lsn;
        own_snap_wms.push(b_c);
        for (&other_ord, other) in volumes.iter() {
            if other_ord != vol
                && other.flags.load(Ordering::Relaxed) & crate::manifest::VOLUME_FLAG_CLONE_LINEAGE
                    != 0
                && other.branched_at_lsn > b_c
            {
                own_snap_wms.push(other.branched_at_lsn);
            }
        }
        return own_snap_wms;
    }
    // BFG (clone-SOURCE arm — replaces the deleted page-rc `rc > 1`
    // floor for `repro_drop_free`): a NON-clone volume can still share L2P pages
    // with a clone of one of its (possibly already-dropped) snapshots — onyx
    // allows dropping a snapshot that has live clones, and promotion is lite
    // (clears `parent_vol_ord`, never COW-divides the page tree), so after the
    // linking snapshot is gone nothing else pins those shared pages. Without a
    // pin the non-clone COW-kill would recycle a page a clone still reads =
    // premature free. Pin conservatively on EVERY clone's branch point: a clone
    // born at `B` shares all origin pages born `<= B`, and a precise lineage walk
    // can't see a promoted ex-clone (sticky flag, cleared `parent_vol_ord`), so —
    // exactly as the CLONE arm's descendant term — take the all-clone superset.
    // The resulting over-COW is benign. A volume that was never cloned takes
    // none of it: its page dead list then holds exactly what its own snapshots
    // pin, which `drop_snapshot` relies on.
    if target.flags.load(Ordering::Relaxed) & crate::manifest::VOLUME_FLAG_CLONE_SOURCE == 0 {
        return Vec::new();
    }
    let mut clone_branches = Vec::new();
    for other in volumes.values() {
        if other.flags.load(Ordering::Relaxed) & crate::manifest::VOLUME_FLAG_CLONE_LINEAGE != 0 {
            clone_branches.push(other.branched_at_lsn);
        }
    }
    clone_branches
}

/// Result of [`Db::drop_volume`].
#[derive(Clone, Debug)]
pub struct DropVolumeReport {
    /// Ordinal of the volume that was dropped.
    pub vol_ord: VolumeOrdinal,
    /// Number of metadb pages released back to the page store.
    pub pages_freed: usize,
    /// BFG: clone promotion-edge PBAs whose global
    /// PBA-rc reached 0 during the survivor-gated decref AND that no surviving
    /// root still maps. Surfaced to onyx as `pba_freed` cleanups so the LV3
    /// block is reclaimed (closing the clone-promotion over-pin leak). Empty
    /// for non-clone volumes and under rc-authoritative reclaim.
    pub freed_pbas: Vec<Pba>,
}
