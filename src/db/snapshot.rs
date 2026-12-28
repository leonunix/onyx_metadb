use super::l2p::acquire_l2p_read_view;
use super::*;
use crate::paged::read_view::{PinView, ReadView};

/// Max rollback ops packed into one restore transaction. Diffs at or below
/// this size restore atomically in a single WAL record; larger diffs chunk
/// across transactions (each atomic, the whole restore re-runnable).
const RESTORE_MAX_OPS_PER_TX: usize = 16_384;

impl Db {
    // -------- snapshot operations -----------------------------------------

    /// Take a snapshot of volume `vol_ord`'s L2P state. Returns the new
    /// snapshot id. Unknown volume ordinals surface as `InvalidArgument`.
    ///
    /// Refcount state is global, so the snapshot only captures the target
    /// volume's L2P shard roots + an incref on each so the snapshot's view
    /// outlives subsequent COW writes on the target volume.
    ///
    /// Enqueues a [`SyncTaskOp::TakeSnapshot`] task against the current open
    /// BFG group (under a `bfg.enter()` guard so the group cannot promote before
    /// the task is queued), forces that group to sync, and blocks for exactly
    /// that group. The sync cycle does the real work in syncing context
    /// ([`Db::stage_pending_snapshots`]): it captures the roots it is flushing
    /// this cycle, journals a `LifecycleOp::TakeSnapshot`, stages the incref
    /// into the open group slot, and inserts the `SnapshotEntry`, all durable
    /// atomically with that group's manifest commit. The outcome comes back
    /// through the task's result slot.
    ///
    /// Holds `drop_gate.write()` for the whole capture/force-sync window
    /// (like the publish phase of [`Self::drop_snapshot`]). The original forced-sync poisoning design ran
    /// commit-concurrently (no `drop_gate.write`) so foreground writers never
    /// blocked — but that was UNSOUND: a writer `commit_ops` overlapping the
    /// forced sync could COW the target volume (or a clone of it), retiring a
    /// page the just-captured snapshot roots still reference, and that cycle's
    /// reclaim then freed it → premature free surfacing as a later
    /// `drop_snapshot`/`drop_volume` shadow or reopen `got Free`. Excluding
    /// commits (they take `drop_gate.read`) for the snapshot's capture+sync
    /// closes the window. Deadlock-free: no thread the force waits on ever
    /// blocks on `drop_gate`. The sync/quiesce workers never take it, and the
    /// L2P prefold worker, which a sync cycle waits for, only `try_read`s it
    /// (`src/db/tests/lifecycle_prefold.rs`). (Reproducers for the window:
    /// `tests/concurrent_snapshot_clone_warm_unguarded.rs`.)
    pub fn take_snapshot(&self, vol_ord: VolumeOrdinal) -> Result<SnapshotId> {
        let _op_guard = self.lifecycle_op_lock.lock();
        // Validate the volume up front so an unknown ordinal short-circuits
        // with a clean `InvalidArgument` before anything is queued.
        let _ = self.volume(vol_ord)?;

        // Exclude concurrent `commit_ops` (they take `drop_gate.read`) for the
        // entire capture + forced-sync window so no COW can retire a page the
        // snapshot roots we capture still reference. Nothing the force/wait
        // below depends on blocks on `drop_gate`, so holding write across it
        // is deadlock-free (see above). Mirrors `drop_snapshot`.
        let _drop_guard = self.drop_gate.write();

        // A prior forced sync failed non-recoverably and poisoned the subsystem
        // (the BFG slot it left in Syncing can never complete). Reject new
        // snapshots fast in both thread modes instead of queueing a task that
        // would hang in `wait_until_synced` / `flush_with_gate`.
        if let Some(err) = self.sync_poison_error() {
            return Err(err);
        }
        // A commit that failed while it was applied may have left pages behind
        // that are younger than the last completed LSN. The snapshot would hold
        // them, yet the next COW would take them for the head's own.
        if let Some(err) = self.commit_poison_error() {
            return Err(err);
        }

        // Enqueue the snapshot as a BFG sync task and force the open BFG to
        // sync. The actual work — capture the volume's just-flushed roots,
        // journal a `LifecycleOp::TakeSnapshot`, stage the per-root incref,
        // and insert the `SnapshotEntry` — runs in syncing context
        // ([`Db::stage_pending_snapshots`]), durable atomically with that
        // BFG's manifest commit.
        let result: Arc<Mutex<Option<Result<SnapshotId>>>> = Arc::new(Mutex::new(None));
        let target = {
            // Hold `bfg.enter()` across the push so the open BFG cannot
            // promote-to-syncing before our task is queued; otherwise the
            // cycle that syncs `target` could miss it (the enqueue/roll
            // race). Dropping the guard before forcing the sync below
            // avoids the reverse wait (sync waits for the guard).
            let guard = self.bfg.enter();
            let target = guard.bfg();
            self.pending_sync_tasks.lock().push(PendingSyncTask {
                op: SyncTaskOp::TakeSnapshot { vol_ord },
                target_bfg: target,
                result: result.clone(),
                committed_entry: None,
            });
            target
        };

        // Drive `target` to sync and block until it is durable.
        if self.bfg_threads_enabled {
            self.bfg_quiesce_notifier.signal_force(target);
            if !self.bfg.wait_until_synced(target) {
                // The sync thread's cycle failed and aborted the subsystem.
                // Drop our orphaned task and surface the restart-required error
                // instead of hanging. (`poison_sync` also drains pending tasks,
                // so this remove is belt-and-suspenders.)
                self.remove_pending_sync_task(&result);
                return Err(self.sync_poison_error().unwrap_or_else(|| {
                    MetaDbError::Corruption("bfg sync aborted; restart required".into())
                }));
            }
        } else if let Err(err) = self.flush_with_gate(crate::metrics::FlushKind::Forced) {
            // Threads-off: we drove the cycle inline and it failed. Remove
            // our orphaned task so a later flush doesn't resurrect it, then
            // surface the error.
            self.remove_pending_sync_task(&result);
            return Err(err);
        }

        // The cycle filled the result before advancing `checkpoint_bfg`
        // (threads-on) / returning (threads-off), so it is set now.
        match result.lock().take() {
            Some(outcome) => outcome,
            None => {
                // `target` synced without processing our task. The
                // `bfg.enter()` guard makes this unreachable in normal
                // operation (the task is always queued before `target`
                // promotes-to-syncing); treat it defensively.
                self.remove_pending_sync_task(&result);
                Err(MetaDbError::Corruption(
                    "take_snapshot: sync cycle completed without processing the queued task".into(),
                ))
            }
        }
    }

    /// Remove a still-queued sync task (matched by result-`Arc` identity).
    /// Used by the threads-off `take_snapshot` error path to drop a task
    /// whose inline cycle failed before processing it.
    fn remove_pending_sync_task(&self, result: &Arc<Mutex<Option<Result<SnapshotId>>>>) {
        self.pending_sync_tasks
            .lock()
            .retain(|t| !Arc::ptr_eq(&t.result, result));
    }

    /// Open a read-only view of the data as it existed when `id` was taken.
    /// Returns `None` if the snapshot id is unknown or an interrupted
    /// [`drop_snapshot`](Self::drop_snapshot) left it half dropped.
    pub fn snapshot_view(&self, id: SnapshotId) -> Option<SnapshotView<'_>> {
        let guard = self.snapshot_views.read();
        let entry = {
            let manifest_state = self.manifest_state.lock();
            manifest_state.manifest.readable_snapshot(id).ok().cloned()
        }?;
        Some(SnapshotView {
            db: self,
            entry,
            _guard: guard,
        })
    }

    /// Compute the diff between two snapshots. Both snapshots must
    /// belong to the same volume; cross-volume diff is rejected.
    pub fn diff(&self, a: SnapshotId, b: SnapshotId) -> Result<Vec<DiffEntry>> {
        let _guard = self.snapshot_views.read();
        let (vol_ord, a_roots, b_roots) =
            {
                let manifest_state = self.manifest_state.lock();
                let a_entry = manifest_state.manifest.readable_snapshot(a)?;
                let b_entry = manifest_state.manifest.readable_snapshot(b)?;
                if a_entry.vol_ord != b_entry.vol_ord {
                    return Err(MetaDbError::InvalidArgument(format!(
                        "cannot diff snapshots across volumes: {a} on vol {} vs {b} on vol {}",
                        a_entry.vol_ord, b_entry.vol_ord,
                    )));
                }
                (
                    a_entry.vol_ord,
                    a_entry.l2p_shard_roots.clone(),
                    b_entry.l2p_shard_roots.clone(),
                )
            };
        self.diff_roots(vol_ord, &a_roots, &b_roots)
    }

    /// Diff a snapshot against the owning volume's current tree.
    pub fn diff_with_current(&self, snap: SnapshotId) -> Result<Vec<DiffEntry>> {
        let _guard = self.snapshot_views.read();
        let (vol_ord, snap_roots) = {
            let manifest_state = self.manifest_state.lock();
            let entry = manifest_state.manifest.readable_snapshot(snap)?;
            (entry.vol_ord, entry.l2p_shard_roots.clone())
        };

        let volume = self.volume(vol_ord)?;
        if snap_roots.len() != volume.shards.len() {
            return Err(MetaDbError::Corruption(format!(
                "snapshot {snap} has {} roots, volume {vol_ord} has {} shards",
                snap_roots.len(),
                volume.shards.len(),
            )));
        }
        let mut guards: Vec<_> = volume.shards.iter().map(|s| s.tree.write()).collect();
        let mut out = Vec::new();
        for (tree, snap_root) in guards.iter_mut().zip(snap_roots.iter().copied()) {
            let current_root = tree.root();
            out.extend(tree.diff_subtrees(snap_root, current_root)?);
        }
        out.sort_unstable_by_key(DiffEntry::key);
        Ok(out)
    }

    /// Restore the volume owning `snap_id` back to the state captured by that
    /// snapshot, discarding every change made since. Computes the
    /// snapshot→current diff and replays the inverse through the normal
    /// `commit_ops` remap path: each changed LBA is re-pointed at its snapshot
    /// value, and LBAs that did not exist in the snapshot are deleted. The
    /// replaced (diverged) PBAs are dead-listed and reclaimed by the usual
    /// lineage-GC path, exactly like an overwrite; with authoritative refcounts
    /// those nothing refers to any more go to the [`RcFreedSink`].
    ///
    /// Atomicity: applied as a single transaction (one WAL record + fsync)
    /// when the diff fits in one, so a crash leaves either the pre- or
    /// post-restore state. Larger diffs are committed `RESTORE_MAX_OPS_PER_TX`
    /// ops at a time while the walk over both trees goes on; each transaction
    /// is atomic and the whole restore is idempotent — a re-run re-diffs and
    /// converges.
    ///
    /// The caller MUST quiesce the volume (no concurrent writes) for the
    /// duration; onyx stops the volume and drains its write buffer first.
    /// Unknown snapshot ids surface as `InvalidArgument`.
    pub fn restore_volume_to_snapshot(&self, snap_id: SnapshotId) -> Result<RestoreReport> {
        let snapshot = self.manifest_state.lock().manifest.readable_snapshot(snap_id)?.clone();
        let vol_ord = snapshot.vol_ord;
        let volume = self.volume(vol_ord)?;
        let then = snapshot
            .l2p_shard_roots
            .iter()
            .map(|&root| ReadView::of_durable_root(root, &self.page_cache).map(Arc::new))
            .collect::<Result<Vec<_>>>()?;

        // Settle everything before diffing, which reads the trees: they exclude both unfolded
        // l2p_buffer entries AND staged commits (onyx's flusher commits via the
        // staged path, whose tree fold is deferred to the next BFG sync). A
        // forced sync applies the staged commits and folds the buffer into the
        // tree, so the diff sees the volume's full committed state; without it
        // the very overwrites we must roll back are invisible and the restore
        // silently no-ops. The caller's quiescence guarantee means no new writes
        // form between the sync and the diff.
        //
        // That is all this volume needs. Not `force_compact_l2p_buffers`: it empties
        // the buffers of all volumes and is for callers that keep commits away. The
        // others are being written here, and what they commit would find an older
        // mapping under the one it takes out: a read returns that, and the counts are
        // wrong from then on.
        self.flush_with_gate(crate::metrics::FlushKind::Forced)?;

        let mut lbas_remapped: u64 = 0;
        let mut lbas_deleted: u64 = 0;
        let mut last_lsn = self.last_applied_lsn();
        let mut commit = |ops: &[(Lba, Option<L2pValue>)]| -> Result<()> {
            let mut tx = self.begin();
            for &(lba, value) in ops {
                match value {
                    Some(value) => {
                        // Strip the seq: the snapshot value carries its original
                        // (low) commit seq, and `seq_guard_rejects` would drop a
                        // remap whose seq is below the current entry's. Restore is
                        // a deliberate authoritative rollback, so seq=0 (the
                        // guard-bypass sentinel) makes it apply unconditionally;
                        // later real writes get fresh higher seqs and still win.
                        tx.l2p_remap(vol_ord, lba, value.with_seq(0), None);
                        lbas_remapped += 1;
                    }
                    None => {
                        tx.delete(vol_ord, lba);
                        lbas_deleted += 1;
                    }
                }
            }
            let (lsn, outcomes) = tx.commit_with_outcomes()?;
            last_lsn = lsn;
            let freed: FreedMappings = outcomes
                .into_iter()
                .filter_map(|outcome| match outcome {
                    ApplyOutcome::L2pRemap { prev, freed_pba, .. }
                    | ApplyOutcome::L2pDelete { prev, freed_pba } => freed_pba.zip(prev),
                    _ => None,
                })
                .collect();
            if !freed.is_empty()
                && let Some(sink) = self.rc_freed_sink.lock().clone()
            {
                sink(freed);
            }
            Ok(())
        };

        let mut pending: Vec<(Lba, Option<L2pValue>)> = Vec::new();
        let mut cursor = 0;
        loop {
            // What is committed below touches only LBAs behind the cursor, so a
            // view taken anew for each chunk still shows the old state ahead.
            let _pin = self.page_store.epoch().pin();
            let mut now = Vec::with_capacity(then.len());
            let mut next: Option<Lba> = None;
            for (then, shard) in then.iter().zip(volume.shards.iter()) {
                let (view, active_read) = acquire_l2p_read_view(shard);
                for leaf in [then.next_leaf_base(cursor)?, view.next_leaf_base(cursor)?] {
                    next = next.into_iter().chain(leaf).min();
                }
                now.push((view, active_read));
            }
            let Some(start) = next.map(|leaf| leaf.max(cursor)) else {
                break;
            };
            cursor = start.saturating_add(super::chunked::CHUNK_LBAS);
            for (then, (now, _)) in then.iter().zip(&now) {
                let whole = |view: &Arc<ReadView>| [PinView { view: view.clone(), from: 0 }];
                then.for_each_not_in(&(start..cursor), &whole(now), |lba, value| {
                    pending.push((lba, Some(value)));
                    Ok(())
                })?;
                now.for_each_not_in(&(start..cursor), &whole(then), |lba, _| {
                    if then.get(lba)?.is_none() {
                        pending.push((lba, None));
                    }
                    Ok(())
                })?;
            }
            drop(now);
            drop(_pin);
            while pending.len() > RESTORE_MAX_OPS_PER_TX {
                let rest = pending.split_off(RESTORE_MAX_OPS_PER_TX);
                commit(&std::mem::replace(&mut pending, rest))?;
            }
        }
        if !pending.is_empty() {
            commit(&pending)?;
        }

        Ok(RestoreReport {
            snapshot_id: snap_id,
            vol_ord,
            lbas_remapped,
            lbas_deleted,
            lsn: last_lsn,
        })
    }

    /// Called after the L2P `begin_checkpoint` loop (tree guards released),
    /// inside the sync cycle's manifest window. For each queued
    /// [`SyncTaskOp::TakeSnapshot`] targeting `bfg`:
    /// capacity-probe + assign id + write its SnapshotRoots page + build the
    /// `SnapshotEntry` (into `committed_entry`) the FIRST time it is seen.
    ///
    /// BFG: per-L2P-page refcounting was deleted, so this no longer
    /// collects per-page-rc-shard root pids to force-incref. The take is
    /// manifest-only (no lifecycle journal): a crash before the manifest
    /// commit simply loses the (never-committed) snapshot, and the snapshot's
    /// pages stay referenced because the source volume's tree still points at
    /// the shared roots (COW preserves them on the next write).
    pub(crate) fn prepare_pending_snapshot_entries(
        &self,
        bfg: crate::types::Bfg,
        snapshot_roots: &std::collections::HashMap<VolumeOrdinal, Vec<PageId>>,
        snapshot_watermarks: &std::collections::HashMap<VolumeOrdinal, Lsn>,
    ) -> Result<()> {
        let mut tasks = self.pending_sync_tasks.lock();
        for task in tasks.iter_mut().filter(|t| t.target_bfg == bfg) {
            // Build the committed entry once; a retry with `committed_entry`
            // already set is a no-op (the snapshot definition is stable).
            if task.committed_entry.is_none() {
                let SyncTaskOp::TakeSnapshot { vol_ord } = &task.op;
                let vol_ord = *vol_ord;
                let roots = snapshot_roots.get(&vol_ord).cloned().unwrap_or_default();
                if roots.is_empty() {
                    // Force-selected volume must have captured roots; empty ⇒
                    // it vanished / had no shards — reject before side effects.
                    *task.result.lock() = Some(Err(MetaDbError::InvalidArgument(format!(
                        "take_snapshot: no roots captured for volume ordinal {vol_ord}"
                    ))));
                    continue;
                }
                // `created_lsn` = the most recently applied op's lsn (a safe
                // UPPER bound on the captured roots' content for birth/death
                // suppression + lineage). Same monotone space as lite's
                // `*last_applied_lsn.lock()`.
                let created_lsn = *self.last_applied_lsn.lock();
                // v21 (snapshot watermark): the EXACT fold-watermark of the captured roots
                // (`max(root.birth_lsn)`), computed under each shard's
                // `tree.write()` in `run_sync_cycle_body` and passed in here.
                // Feeds the birth COW-kill oracle (NOT `created_lsn`). See
                // `SnapshotEntry::capture_watermark` / `youngest_snap_lsn`.
                let capture_watermark = snapshot_watermarks
                    .get(&vol_ord)
                    .copied()
                    .unwrap_or(created_lsn);
                // Assign the id + capacity-probe under `manifest_state`.
                let id = {
                    let mut ms = self.manifest_state.lock();
                    let id = ms.manifest.next_snapshot_id;
                    let mut probe = ms.manifest.clone();
                    probe.snapshots.push(SnapshotEntry {
                        id,
                        vol_ord,
                        l2p_roots_page: FIRST_DATA_PAGE,
                        created_lsn,
                        l2p_shard_roots: roots.clone().into_boxed_slice(),
                        // Worst-case probe: a non-NULL tail makes the row
                        // the same size as a sealed one (the field is
                        // fixed-width, so this is cosmetic, but keep it
                        // honest).
                        page_dead_list_tail_pid: crate::types::NULL_PAGE,
                        // Fixed-width field; value cosmetic for the probe.
                        capture_watermark,
                        released_below: 0,
                    });
                    probe.next_snapshot_id = id.saturating_add(1);
                    if let Err(e) = probe.check_encodable() {
                        *task.result.lock() = Some(Err(e));
                        continue;
                    }
                    ms.manifest.next_snapshot_id = id.saturating_add(1);
                    id
                };
                // Roots are durable: this cycle's IO phase writes + syncs the
                // sealed L2P pages before the manifest commit.
                let l2p_roots_page =
                    write_snapshot_roots_page(&self.page_store, &roots, created_lsn)?;
                task.committed_entry = Some(SnapshotEntry {
                    id,
                    vol_ord,
                    l2p_roots_page,
                    created_lsn,
                    l2p_shard_roots: roots.clone().into_boxed_slice(),
                    // v18: filled by the page-deadlist seal step; an empty
                    // chain (no page-deaths yet) stays `NULL_PAGE`.
                    page_dead_list_tail_pid: crate::types::NULL_PAGE,
                    // v21 (snapshot watermark): fold-watermark of these captured roots.
                    capture_watermark,
                    released_below: 0,
                });
            }
        }
        Ok(())
    }

    /// Called in [`Db::run_sync_cycle_body`]'s manifest window (under
    /// `apply_gate.write()` + `manifest_state.lock()`). Insert each processed
    /// take's `SnapshotEntry` into the manifest about to be committed.
    /// Id-idempotent on the cycle's abort-retry.
    pub(crate) fn add_pending_snapshot_entries(
        &self,
        manifest: &mut crate::manifest::Manifest,
        bfg: crate::types::Bfg,
    ) {
        let tasks = self.pending_sync_tasks.lock();
        for task in tasks.iter().filter(|t| t.target_bfg == bfg) {
            if let Some(entry) = &task.committed_entry {
                if !manifest.snapshots.iter().any(|s| s.id == entry.id) {
                    let next = entry.id.saturating_add(1);
                    manifest.snapshots.push(entry.clone());
                    manifest.next_snapshot_id = manifest.next_snapshot_id.max(next);
                }
            }
        }
    }

    /// BFG — seal each pending take's page-deadlist. Called
    /// in `run_sync_cycle_body`'s manifest window AFTER the page dead-list
    /// override map is built and BEFORE `refresh_manifest_from_checkpoints`.
    ///
    /// The new snapshot inherits the head volume's page-deadlist chain as
    /// it stands after this cycle's drain — the chain tail is the override
    /// tail when a segment was written this round, else the pre-existing
    /// durable anchor. The head then resets to a fresh empty chain (so
    /// deaths after this snapshot accumulate into the NEXT snapshot's
    /// deadlist). The reset is split across the commit boundary like
    /// the normal anchor promotion: this writes `(NULL,NULL)` into the
    /// override map so `refresh` stamps NULL manifest anchors, and returns
    /// the volume ordinals whose in-memory atomics the caller must reset
    /// to `NULL_PAGE` post-commit. The inherited tail is stamped onto the
    /// pending `SnapshotEntry` (committed atomically by
    /// `add_pending_snapshot_entries`).
    pub(crate) fn seal_pending_snapshot_page_deadlists(
        &self,
        bfg: crate::types::Bfg,
        volumes: &[Arc<Volume>],
        page_dead_list_overrides: &mut std::collections::HashMap<VolumeOrdinal, (PageId, PageId)>,
    ) -> Vec<VolumeOrdinal> {
        use std::sync::atomic::Ordering;
        let mut resets: Vec<VolumeOrdinal> = Vec::new();
        let mut tasks = self.pending_sync_tasks.lock();
        for task in tasks.iter_mut().filter(|t| t.target_bfg == bfg) {
            let Some(entry) = task.committed_entry.as_mut() else {
                continue;
            };
            let SyncTaskOp::TakeSnapshot { vol_ord } = &task.op;
            let vol_ord = *vol_ord;
            let inherited_tail = page_dead_list_overrides
                .get(&vol_ord)
                .map(|(_, t)| *t)
                .unwrap_or_else(|| {
                    volumes
                        .iter()
                        .find(|v| v.ord == vol_ord)
                        .map(|v| v.page_dead_list_tail_pid.load(Ordering::Acquire))
                        .unwrap_or(crate::types::NULL_PAGE)
                });
            entry.page_dead_list_tail_pid = inherited_tail;
            page_dead_list_overrides
                .insert(vol_ord, (crate::types::NULL_PAGE, crate::types::NULL_PAGE));
            resets.push(vol_ord);
        }
        resets
    }

    /// Post-manifest-commit completion for queued snapshots. The manifest with
    /// the new `SnapshotEntry`s is durable, so report `Ok(id)` to each
    /// `take_snapshot` caller, warm the per-volume `SnapInfo` cache, and
    /// dequeue. Capacity-rejected tasks (`result` already `Err`) are dequeued too.
    ///
    /// The caller (`run_sync_cycle_body`) invokes this inside the
    /// `apply_gate.write()` window (after the manifest commit, before dropping
    /// the gate). The `SnapInfo` cache warm must be visible to every apply that
    /// runs once the gate releases, or a concurrent COW could recycle the new
    /// snapshot's root against a cold cache (page-rc floor that masked this is
    /// gone). Takes only the `snap_info_cache` + `pending_sync_tasks` leaf
    /// mutexes (no `manifest_state`); lock order `apply_gate -> snap_info_cache`
    /// matches the read path.
    pub(crate) fn finish_pending_snapshots(&self, bfg: crate::types::Bfg) {
        let mut cache = self.snap_info_cache.lock();
        let mut tasks = self.pending_sync_tasks.lock();
        tasks.retain(|t| {
            if t.target_bfg != bfg {
                return true;
            }
            if let Some(entry) = &t.committed_entry {
                cache
                    .entry(entry.vol_ord)
                    .or_default()
                    .push(SnapInfo::new(entry, true));
                *t.result.lock() = Some(Ok(entry.id));
                return false;
            }
            // Capacity-rejected (result already Err) → dequeue. Anything
            // else (unprocessed) stays queued for a later cycle.
            t.result.lock().is_none()
        });
    }
}

/// Result of [`Db::restore_volume_to_snapshot`].
#[derive(Clone, Debug)]
pub struct RestoreReport {
    /// Snapshot the volume was restored to.
    pub snapshot_id: SnapshotId,
    /// Volume that was restored.
    pub vol_ord: VolumeOrdinal,
    /// Count of LBAs re-pointed back to their snapshot value.
    pub lbas_remapped: u64,
    /// Count of LBAs deleted (live now, absent in the snapshot).
    pub lbas_deleted: u64,
    /// LSN of the final rollback commit (equals the prior `last_applied_lsn`
    /// when the diff was empty / nothing to do).
    pub lsn: Lsn,
}

/// Result of [`Db::drop_snapshot`].
#[derive(Clone, Debug)]
pub struct DropReport {
    /// Id of the snapshot that was dropped.
    pub snapshot_id: SnapshotId,
    /// Number of L2P pages only this snapshot held, released to the page store.
    pub pages_freed: usize,
    /// SPEC §3.3 leaf-rc-suppress compensation output: every pba whose
    /// refcount hit zero during the drop. Adapter hands these to
    /// [`Db::cleanup_dedup_for_dead_pbas`] and its `SpaceAllocator`.
    pub freed_pbas: Vec<Pba>,
}

/// Read-only view of the tree as it existed when a snapshot was taken.
pub struct SnapshotView<'a> {
    db: &'a Db,
    entry: SnapshotEntry,
    _guard: RwLockReadGuard<'a, ()>,
}

impl<'a> SnapshotView<'a> {
    /// Snapshot id this view is bound to.
    pub fn id(&self) -> SnapshotId {
        self.entry.id
    }

    /// LSN at which the snapshot was taken.
    pub fn created_lsn(&self) -> Lsn {
        self.entry.created_lsn
    }

    /// Ordinal of the volume this snapshot captures.
    pub fn vol_ord(&self) -> VolumeOrdinal {
        self.entry.vol_ord
    }

    /// Point lookup as of the snapshot's LSN. Lock-free via
    /// [`crate::paged::ReadView`] rooted at the snapshot's per-shard
    /// pid; the overlay is empty because `take_snapshot` always
    /// flushes first. The epoch pin keeps deferred-reclaim from
    /// physically freeing pages we're walking; `snapshot_views.read()`
    /// (held by `_guard`) excludes `drop_snapshot` from removing the
    /// snapshot entry while a view is alive.
    pub fn get(&self, lba: Lba) -> Result<Option<L2pValue>> {
        let _pin = self.db.page_store.epoch().pin();
        let volume = self.db.volume(self.entry.vol_ord)?;
        let sid = shard_for_key_l2p(&volume.shards, lba);
        let snap_root = self.entry.l2p_shard_roots[sid];
        let page_cache = volume.shards[sid].read_view.read().page_cache().clone();
        let snap_view = crate::paged::ReadView::of_durable_root(snap_root, &page_cache)?;
        snap_view.get(lba)
    }

    /// Range scan as of the snapshot's LSN.
    pub fn range<R: RangeBounds<Lba>>(&self, range: R) -> Result<DbRangeIter> {
        self.db.collect_range_for_roots(
            self.entry.vol_ord,
            &self.entry.l2p_shard_roots,
            OwnedRange::new(range),
        )
    }
}

/// Seal `vol`'s page-death accumulators (every shard, deaths `<= cut`) into one
/// durable segment appended to its head chain and bump the in-memory anchors;
/// the caller's next manifest commit records them. On IO failure every shard
/// gets its records back. Used by the open path's recovery commit.
pub(in crate::db) fn seal_page_dead_list_accumulator(
    page_store: &crate::page_store::PageStore,
    vol: &Volume,
    cut: Lsn,
) -> Result<()> {
    use std::sync::atomic::Ordering;
    // H1: drain EVERY shard accumulator at the uniform `cut`. Sound (unlike
    // the steady flush, which must use a per-shard bound) only when every
    // shard is folded to `cut` and made durable by the caller's next commit:
    // the open path's recovery commit flushes every shard after replay. Each
    // shard's durable root then reflects all its deaths <= cut. The per-shard
    // drains merge into ONE segment (single chain); `provenance` lets the
    // IO-failure path restore each sub-vec to its own accumulator so the
    // caller can retry.
    let mut records: Vec<crate::deadlist::DeadRecord> = Vec::new();
    let mut provenance: Vec<(usize, Vec<crate::deadlist::DeadRecord>)> = Vec::new();
    for (s_idx, acc) in vol.page_dead_list.iter().enumerate() {
        let recs = acc.drain_up_to_lsn(cut);
        if !recs.is_empty() {
            records.extend_from_slice(&recs);
            provenance.push((s_idx, recs));
        }
    }
    if records.is_empty() {
        return Ok(());
    }
    let old_tail = vol.page_dead_list_tail_pid.load(Ordering::Acquire);
    let old_head = vol.page_dead_list_head_pid.load(Ordering::Acquire);
    let sealed = (|| -> Result<PageId> {
        let page_count = crate::deadlist::segment_pages_for(records.len());
        let start = page_store.allocate_run(page_count)?;
        let pages = crate::deadlist::build_segment_pages(
            start,
            &records,
            old_tail,
            cut,
            page_store.seal_epoch(),
        );
        let sealed_pages: Vec<(PageId, Arc<crate::page::Page>)> =
            pages.into_iter().map(|(p, pg)| (p, Arc::new(pg))).collect();
        page_store.write_sealed_page_runs(sealed_pages)?;
        // Durable before the anchor bump so the about-to-be-committed
        // anchor can never reference an unsynced segment.
        page_store.sync()?;
        Ok(start)
    })();
    match sealed {
        Ok(start) => {
            let new_head = if old_head == crate::types::NULL_PAGE {
                start
            } else {
                old_head
            };
            vol.page_dead_list_head_pid
                .store(new_head, Ordering::Release);
            vol.page_dead_list_tail_pid.store(start, Ordering::Release);
            Ok(())
        }
        Err(e) => {
            // Restore each shard's drained records to its OWN accumulator so
            // the aborted drop can be retried without losing or mis-binding
            // them (a flat restore into shard 0 would corrupt the per-shard
            // seal bound on the next attempt).
            for (s_idx, recs) in provenance {
                vol.page_dead_list[s_idx].restore_front(recs);
            }
            Err(e)
        }
    }
}

/// Livelist counterpart of [`seal_page_dead_list_accumulator`]: persist `vol`'s
/// buffered clone-livelist events (ALLOC/FREE of clone-private L2P pages,
/// `event_lsn <= cut`) as one segment appended to its live chain and bump the
/// in-memory anchors for the caller's next manifest commit. Same soundness
/// condition: every shard is folded to `cut` and made durable by that commit
/// (the open path's recovery commit).
pub(in crate::db) fn seal_page_live_list(
    page_store: &crate::page_store::PageStore,
    vol: &Volume,
    cut: Lsn,
) -> Result<()> {
    use std::sync::atomic::Ordering;
    let records = vol.page_live_list.drain_up_to_lsn(cut);
    if records.is_empty() {
        return Ok(());
    }
    let old_tail = vol.page_live_list_tail_pid.load(Ordering::Acquire);
    let old_head = vol.page_live_list_head_pid.load(Ordering::Acquire);
    let sealed = (|| -> Result<PageId> {
        let page_count = crate::livelist::segment_pages_for(records.len());
        let start = page_store.allocate_run(page_count)?;
        let pages = crate::livelist::build_segment_pages(
            start,
            &records,
            old_tail,
            cut,
            page_store.seal_epoch(),
        );
        let sealed_pages: Vec<(PageId, Arc<crate::page::Page>)> =
            pages.into_iter().map(|(p, pg)| (p, Arc::new(pg))).collect();
        page_store.write_sealed_page_runs(sealed_pages)?;
        page_store.sync()?;
        Ok(start)
    })();
    match sealed {
        Ok(start) => {
            let new_head = if old_head == crate::types::NULL_PAGE {
                start
            } else {
                old_head
            };
            vol.page_live_list_head_pid.store(new_head, Ordering::Release);
            vol.page_live_list_tail_pid.store(start, Ordering::Release);
            Ok(())
        }
        Err(e) => {
            vol.page_live_list.restore_front(records);
            Err(e)
        }
    }
}

