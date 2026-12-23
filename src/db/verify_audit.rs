use super::*;

/// Audit this already-open `Db` for structural consistency (orphan pages,
/// live/free conflicts, optional birth-shadow / clone-livelist checks) — the
/// `Db`-level counterpart of [`crate::verify::verify_path`] for callers that
/// already have a live handle (chunklet-backed metadb has no plain file to
/// hand `verify_path` a path to). Purely read-only: reads the current durable
/// manifest and scans `page_store`, no page store or manifest mutation.
impl Db {
    pub fn verify(
        &self,
        options: crate::verify::VerifyOptions,
    ) -> Result<crate::verify::VerifyReport> {
        let loaded = match crate::manifest::ManifestStore::load_latest(&self.page_store)? {
            Some(loaded) => loaded,
            None => {
                let mut report = crate::verify::VerifyReport {
                    high_water: self.page_store.high_water(),
                    ..crate::verify::VerifyReport::default()
                };
                report
                    .issues
                    .push("no valid manifest slot could be decoded".into());
                return Ok(report);
            }
        };
        crate::verify::verify_page_store(&self.page_store, &loaded, options)
    }
}

/// Result of [`Db::audit_refcounts`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RefcountAudit {
    /// Distinct PBAs examined: every claimed head PBA plus every PBA the ledger
    /// holds a non-zero (or pending) count for.
    pub pbas: u64,
    pub matching: u64,
    /// rc below the claim count — a reclaim trusting rc frees a live block.
    pub under: u64,
    /// rc above the claim count — leaked (never reclaimed).
    pub over: u64,
    /// `(pba, rc, claims)` for up to `sample_limit` mismatches.
    pub samples: Vec<(Pba, u32, u32)>,
}

impl RefcountAudit {
    pub fn is_clean(&self) -> bool {
        self.under == 0 && self.over == 0
    }
}

impl Db {
    /// Audit the refcount ledger against the references that should hold
    /// it: one per dedup_index entry on its head PBA, plus — under
    /// `rc_authoritative_reclaim` — one per live non-zero L2P mapping of its
    /// head PBA. The logical views are used throughout (L2P buffer over the
    /// tree, dedup staging over the cuckoo, pending slots + segments over the
    /// refcount array), so the audit is exact at any quiescent point, not only
    /// right after a checkpoint. Holds `drop_gate.write` (no commit can apply)
    /// for the duration. Refuses databases with snapshots or clones, whose
    /// snapshot-pin suppression and promotion edges this rule does not model.
    pub fn audit_refcounts(&self, sample_limit: usize) -> Result<RefcountAudit> {
        let _drop_guard = self.drop_gate.write();
        self.wait_apply_idle();
        let manifest = self.manifest();
        if !manifest.snapshots.is_empty()
            || manifest.volumes.iter().any(|v| v.parent_vol_ord.is_some())
        {
            return Err(MetaDbError::InvalidArgument(
                "audit_refcounts does not model snapshots or clones".into(),
            ));
        }
        let mut claims: HashMap<Pba, u32> = HashMap::new();
        if self.rc_authoritative_reclaim {
            let ords: Vec<VolumeOrdinal> = self.volumes.read().keys().copied().collect();
            for ord in ords {
                // The consistent scan is a SUPERSET walk (tree, then buffer:
                // an LBA in both is visited twice, a buffered delete still
                // shows its tree value). Collect the LBAs, then read each one's
                // current value through the buffer-aware point lookup.
                let mut lbas: Vec<Lba> = Vec::new();
                self.scan_l2p_live_consistent(ord, |lba, _value| {
                    lbas.push(lba);
                    Ok(())
                })?;
                lbas.sort_unstable();
                lbas.dedup();
                for chunk in lbas.chunks(65_536) {
                    for value in self.multi_get(ord, chunk)?.into_iter().flatten() {
                        // Zero-flag values carry no PBA reference (`stage_rc_net`).
                        if value.0[27] & 0x02 == 0 {
                            *claims.entry(value.head_pba()).or_insert(0) += 1;
                        }
                    }
                }
            }
        }
        for (_hash, value) in self.dedup_index.iter()? {
            *claims.entry(value.head_pba()).or_insert(0) += 1;
        }
        let mut pbas: Vec<Pba> = claims.keys().copied().collect();
        for shard in self.refcount_shards.iter() {
            pbas.extend(shard.rc.iter_live()?.into_iter().map(|(pba, _)| pba));
            pbas.extend(shard.rc.pending_pbas());
        }
        pbas.sort_unstable();
        pbas.dedup();
        let mut audit = RefcountAudit::default();
        for chunk in pbas.chunks(65_536) {
            let rcs = self.multi_get_refcount_consistent(chunk)?;
            for (&pba, rc) in chunk.iter().zip(rcs) {
                let want = claims.get(&pba).copied().unwrap_or(0);
                if rc == 0 && want == 0 {
                    continue;
                }
                audit.pbas += 1;
                match rc.cmp(&want) {
                    std::cmp::Ordering::Equal => audit.matching += 1,
                    std::cmp::Ordering::Less => audit.under += 1,
                    std::cmp::Ordering::Greater => audit.over += 1,
                }
                if rc != want && audit.samples.len() < sample_limit {
                    audit.samples.push((pba, rc, want));
                }
            }
        }
        Ok(audit)
    }
}

/// Result of [`Db::repair_refcounts`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RefcountRepair {
    /// The audit before any change.
    pub before: RefcountAudit,
    /// Deltas staged (one per mismatching PBA; 0 on a dry run).
    pub repaired: u64,
    /// The audit after the repair checkpoint (equals `before` on a dry run).
    pub after: RefcountAudit,
}

impl Db {
    /// Repair the refcount ledger to the claims [`Self::audit_refcounts`]
    /// counts: stage `claims - rc` for every mismatching PBA as one rc-only
    /// commit, then force a checkpoint and re-audit. `dry_run` only audits.
    /// Same scope as the audit (no snapshots / clones); meant for an offline
    /// open — nothing may commit concurrently, since the claims are computed
    /// before the deltas are staged.
    pub fn repair_refcounts(&self, dry_run: bool, sample_limit: usize) -> Result<RefcountRepair> {
        let before = self.audit_refcounts(usize::MAX)?;
        let mut repair = RefcountRepair {
            before: before.clone(),
            ..RefcountRepair::default()
        };
        repair.before.samples.truncate(sample_limit);
        if dry_run || before.is_clean() {
            repair.after = repair.before.clone();
            return Ok(repair);
        }
        let deltas: Vec<(Pba, i64)> = before
            .samples
            .iter()
            .map(|&(pba, rc, want)| (pba, i64::from(want) - i64::from(rc)))
            .collect();
        self.stage_rc_deltas(&deltas)?;
        repair.repaired = deltas.len() as u64;
        self.flush()?;
        repair.after = self.audit_refcounts(sample_limit)?;
        Ok(repair)
    }

    /// Stage raw refcount deltas as one rc-only commit, with
    /// `commit_free_pbas`'s LSN discipline: a reserved LSN — above every page
    /// generation, so neither the stage- nor the fold-time replay-skip can
    /// drop a delta — stamped into the open BFG. Durable at the next
    /// checkpoint.
    pub(crate) fn stage_rc_deltas(&self, deltas: &[(Pba, i64)]) -> Result<()> {
        let _drop_guard = self.drop_gate.read();
        self.stage_rc_deltas_gated(deltas).map(|_| ())
    }

    /// The caller holds `drop_gate`. Returns the PBAs a delta brought to zero.
    pub(super) fn stage_rc_deltas_gated(&self, deltas: &[(Pba, i64)]) -> Result<Vec<Pba>> {
        let bfg_guard = self.bfg.enter();
        let slot = self.reserve_apply_slot(Some(DispatchFootprint::global()))?;
        let lsn = slot.lsn();
        bfg_guard.record_lsn(lsn);
        self.mark_wal_durable_and_wait_for_dispatch(lsn)?;
        let _apply_guard = self.acquire_commit_apply_gate(lsn);
        let _active = self.enter_active_apply(lsn);
        let mut freed = Vec::new();
        for &(pba, delta) in deltas {
            let sid = crate::db::apply::shard_for_key(&self.refcount_shards, pba);
            let (before, after) = self.refcount_shards[sid].rc.stage_unskippable(
                bfg_guard.bfg(),
                pba,
                delta,
                lsn,
            )?;
            if before > 0 && after == 0 {
                freed.push(pba);
            }
        }
        slot.finish()?;
        Ok(freed)
    }
}
