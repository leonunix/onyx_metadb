use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, Ordering};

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
    /// rc above the claim count — leaked (never reclaimed). With snapshots or
    /// clones around that says nothing: what only they hold counts too.
    pub over: u64,
    /// There are snapshots or clones, so a claim is only the least that a count
    /// has to be: see [`Db::audit_refcounts`].
    pub has_snapshots: bool,
    /// `(pba, rc, claims)` for up to `sample_limit` mismatches.
    pub samples: Vec<(Pba, u32, u32)>,
}

impl RefcountAudit {
    pub fn is_clean(&self) -> bool {
        self.under == 0 && (self.over == 0 || self.has_snapshots)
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
    /// for the duration, and takes two bytes of memory per block of the pool.
    ///
    /// With snapshots or clones around the claims are a lower bound: those of the
    /// dedup index and of the volumes that are no clones as above, and at least
    /// one on whatever a snapshot or a clone maps. Less than that is a block that
    /// is or will be given away while something refers to it.
    pub fn audit_refcounts(&self, sample_limit: usize) -> Result<RefcountAudit> {
        let _drop_guard = self.drop_gate.write();
        self.wait_apply_idle();
        let manifest = self.manifest();
        let has_snapshots = !manifest.snapshots.is_empty()
            || manifest.volumes.iter().any(|v| v.parent_vol_ord.is_some());
        // Deltas that no page holds yet: read these PBAs one by one.
        let mut pending: Vec<Pba> = Vec::new();
        for shard in self.refcount_shards.iter() {
            pending.extend(shard.rc.pending_pbas());
        }
        pending.sort_unstable();
        pending.dedup();
        let mut pending_rc: HashMap<Pba, u32> = HashMap::with_capacity(pending.len());
        for chunk in pending.chunks(65_536) {
            let rcs = self.multi_get_refcount_consistent(chunk)?;
            pending_rc.extend(chunk.iter().copied().zip(rcs));
        }

        let array_end = self.refcount_shards.iter().map(|shard| shard.rc.pba_end()).max();
        let pending_end = pending.last().map(|&pba| pba + 1);
        let end = array_end.max(pending_end).unwrap_or(0);
        let rcs = Counts::new(end);
        pending_rc.iter().for_each(|(&pba, &rc)| rcs.add(pba, rc));
        for shard in self.refcount_shards.iter() {
            shard.rc.for_each_live_parallel(AUDIT_THREADS, |pba, rc| {
                if pending_rc.is_empty() || !pending_rc.contains_key(&pba) {
                    rcs.add(pba, rc);
                }
            })?;
        }

        let claims = Counts::new(end);
        if self.rc_authoritative_reclaim {
            let volumes: Vec<_> = self.volumes.read().values().cloned().collect();
            let is_clone = |volume: &&Arc<Volume>| volume.parent_vol_ord.read().is_some();
            for volume in volumes.iter().filter(|volume| !is_clone(volume)) {
                count_l2p_claims(volume, &claims)?;
            }
            // Which of its mappings a clone has from its snapshot does not matter
            // for this.
            let held = Counts::new(end);
            for volume in volumes.iter().filter(is_clone) {
                count_l2p_claims(volume, &held)?;
            }
            self.count_snapshot_claims(&held)?;
            claims.raise_where(&held);
        }
        self.dedup_index.for_each_parallel(AUDIT_THREADS, |_hash, value| {
            claims.add(value.head_pba(), 1);
            Ok(())
        })?;
        let mut audit = compare(&rcs, &claims, sample_limit, has_snapshots);
        audit.has_snapshots = has_snapshots;
        Ok(audit)
    }

    /// Count every mapping of the snapshots on its head PBA, once for each page
    /// that has it. Of a snapshot on its way out, what it still holds.
    fn count_snapshot_claims(&self, claims: &Counts) -> Result<()> {
        let _views = self.snapshot_views.read();
        let _pin = self.page_store.epoch().pin();
        let seen = super::l2p::SeenPages::new(self.page_store.high_water());
        for snapshot in &self.snapshots() {
            for &root in snapshot.l2p_shard_roots.iter() {
                let view = crate::paged::ReadView::of_durable_root(root, &self.page_cache)?;
                let parents = view.leaf_parents(snapshot.released_below)?;
                crate::par::for_each_index(AUDIT_THREADS, parents.len(), |i| {
                    view.visit_leaf_parent(&parents[i], |pid| seen.insert(pid), |leaf, _, below| {
                        crate::paged::format::leaf_for_each_at(leaf, |lba, value| {
                            if lba >= below {
                                claimed(&value).into_iter().for_each(|pba| claims.add(pba, 1));
                            }
                            Ok(())
                        })
                    })
                })?;
            }
        }
        Ok(())
    }
}

/// The block whose count a mapping is in. Zero-flag values have none
/// (`stage_rc_net`).
fn claimed(value: &L2pValue) -> Option<Pba> {
    (value.0[27] & 0x02 == 0).then(|| value.head_pba())
}

/// Count every live mapping of a volume on its head PBA.
fn count_l2p_claims(volume: &Volume, claims: &Counts) -> Result<()> {
    for shard in volume.shards.iter() {
        let (view, _active_read) = super::l2p::acquire_l2p_read_view(shard);
        let parents = view.leaf_parents(0)?;
        crate::par::for_each_index(AUDIT_THREADS, parents.len(), |i| {
            view.visit_leaf_parent(&parents[i], |_| true, |leaf, _, _| {
                crate::paged::format::leaf_for_each(leaf, |value| {
                    claimed(&value).into_iter().for_each(|pba| claims.add(pba, 1));
                    Ok(())
                })
            })
        })?;
        // The tree still has the value a buffered entry replaces.
        for (lba, entry) in shard.l2p_buffer.merged() {
            let replaced = view.get(lba)?;
            replaced.as_ref().and_then(claimed).into_iter().for_each(|pba| claims.take(pba));
            if !entry.tombstone {
                claimed(&entry.value).into_iter().for_each(|pba| claims.add(pba, 1));
            }
        }
    }
    Ok(())
}

/// Threads of the audit's walks. Each reads in batches.
const AUDIT_THREADS: usize = 32;

/// A count for every PBA of a pool, however large: a byte each, in chunks made
/// on first use. What a byte cannot hold, and PBAs from `end` on, are in a map.
struct Counts {
    chunks: Vec<OnceLock<Box<[AtomicU8]>>>,
    rest: Mutex<HashMap<Pba, u32>>,
}

impl Counts {
    const CHUNK: u64 = 1 << 20;

    fn new(end: Pba) -> Self {
        Self {
            chunks: (0..end.div_ceil(Self::CHUNK)).map(|_| OnceLock::new()).collect(),
            rest: Mutex::default(),
        }
    }

    fn cell(&self, pba: Pba) -> Option<&AtomicU8> {
        let chunk = self.chunks.get((pba / Self::CHUNK) as usize)?;
        let cells = chunk.get_or_init(|| (0..Self::CHUNK).map(|_| AtomicU8::new(0)).collect());
        Some(&cells[(pba % Self::CHUNK) as usize])
    }

    fn add(&self, pba: Pba, count: u32) {
        let mut rest = count;
        if let Some(cell) = self.cell(pba) {
            let add = |held: u8| Some(held.saturating_add(count.min(255) as u8));
            let held = cell.fetch_update(Ordering::Relaxed, Ordering::Relaxed, add);
            rest = (u32::from(held.expect("never refused")) + count).saturating_sub(255);
        }
        if rest > 0 {
            *self.rest.lock().entry(pba).or_default() += rest;
        }
    }

    /// Undo an `add(pba, 1)`. Not side by side with other changes.
    fn take(&self, pba: Pba) {
        if let Some(rest) = self.rest.lock().get_mut(&pba).filter(|rest| **rest > 0) {
            *rest -= 1;
        } else if let Some(cell) = self.cell(pba) {
            cell.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Count at least one wherever `other`, made for the same `end`, has something.
    fn raise_where(&self, other: &Counts) {
        crate::par::for_each_index(AUDIT_THREADS, other.chunks.len(), |index| {
            for (i, held) in other.chunk(index).iter().enumerate() {
                if held.load(Ordering::Relaxed) > 0 {
                    let pba = index as Pba * Self::CHUNK + i as Pba;
                    let cell = self.cell(pba).expect("the same end");
                    cell.fetch_max(1, Ordering::Relaxed);
                }
            }
            Ok(())
        })
        .expect("counting cannot fail");
        let mut rest = self.rest.lock();
        for (&pba, _) in other.rest.lock().iter().filter(|&(_, &held)| held > 0) {
            // Those below the end are in the bytes too.
            if self.cell(pba).is_none() {
                let count = rest.entry(pba).or_default();
                *count = (*count).max(1);
            }
        }
    }

    /// What the bytes of chunk `index` hold; empty for one that was never used.
    fn chunk(&self, index: usize) -> &[AtomicU8] {
        self.chunks[index].get().map_or(&[], |cells| cells)
    }
}

/// Compare counts made for the same `end`. `is_least`: what is above its claims is
/// no example of anything.
fn compare(rcs: &Counts, claims: &Counts, sample_limit: usize, is_least: bool) -> RefcountAudit {
    let audit = Mutex::new(RefcountAudit::default());
    let (more_rc, more_claims) = (rcs.rest.lock(), claims.rest.lock());
    let more = |map: &HashMap<Pba, u32>, pba| map.get(&pba).copied().unwrap_or(0);
    let note = |audit: &mut RefcountAudit, pba, rc: u32, want: u32| {
        audit.pbas += 1;
        match rc.cmp(&want) {
            std::cmp::Ordering::Equal => audit.matching += 1,
            std::cmp::Ordering::Less => audit.under += 1,
            std::cmp::Ordering::Greater => audit.over += 1,
        }
        if rc != want && !(is_least && rc > want) && audit.samples.len() < sample_limit {
            audit.samples.push((pba, rc, want));
        }
    };
    crate::par::for_each_index(AUDIT_THREADS, rcs.chunks.len(), |index| {
        let (rc, want) = (rcs.chunk(index), claims.chunk(index));
        let mut found = RefcountAudit::default();
        for i in 0..rc.len().max(want.len()) {
            let held = |cells: &[AtomicU8]| {
                cells.get(i).map_or(0, |cell| u32::from(cell.load(Ordering::Relaxed)))
            };
            let (mut rc, mut want) = (held(rc), held(want));
            let pba = index as Pba * Counts::CHUNK + i as Pba;
            if rc == 255 || want == 255 {
                rc += more(&more_rc, pba);
                want += more(&more_claims, pba);
            }
            if rc != 0 || want != 0 {
                note(&mut found, pba, rc, want);
            }
        }
        let mut audit = audit.lock();
        audit.pbas += found.pbas;
        audit.matching += found.matching;
        audit.under += found.under;
        audit.over += found.over;
        let room = sample_limit - audit.samples.len();
        audit.samples.extend(found.samples.into_iter().take(room));
        Ok(())
    })
    .expect("comparing cannot fail");
    let mut audit = audit.into_inner();
    let end = rcs.chunks.len() as Pba * Counts::CHUNK;
    for (&pba, &want) in more_claims.iter().filter(|&(&pba, &want)| pba >= end && want > 0) {
        note(&mut audit, pba, 0, want);
    }
    audit.samples.sort_unstable();
    audit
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
    /// Refuses databases with snapshots or clones; meant for an offline
    /// open — nothing may commit concurrently, since the claims are computed
    /// before the deltas are staged.
    pub fn repair_refcounts(&self, dry_run: bool, sample_limit: usize) -> Result<RefcountRepair> {
        let before = self.audit_refcounts(usize::MAX)?;
        if before.has_snapshots && !dry_run {
            return Err(MetaDbError::InvalidArgument(
                "repair_refcounts cannot tell what a count should be with snapshots or clones".into(),
            ));
        }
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
