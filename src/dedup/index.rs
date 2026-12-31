//! `DedupIndex`: four-tier dedup_index facade.
//!
//! Composes [L0 sketch](super::FpSketch), the BFG-slotted
//! [staging](super::staging) layer, [L1 hot cache](super::L1HotCache), and the
//! [L3 cuckoo table](super::CuckooHash) into a single `(hash → value)` store.
//!
//! # Read flow
//!
//! ```text
//! lookup(hash):
//!   fp = fp_of(hash)
//!   if !L0.contains(hash) → return None            // 99% all-miss path
//!   match staging.lookup(hash):                    // newest staged mutation
//!     Present(v) → return Some(v); Tombstone → return None
//!   match L1.lookup(fp, hash): Hit(v) → return Some(v)
//!   L3 (NEW, then OLD during a resize) → warm L1 → return
//! ```
//!
//! # Write flow: staged, then drained by the checkpoint
//!
//! Apply only stages ([`DedupIndex::stage_put`] / [`DedupIndex::stage_delete`]
//! into the commit's BFG slot, plus an L0 insert for puts). The sync cycle for
//! BFG `b` runs [`DedupIndex::prepare_checkpoint`] on slot `b`: a COW txn over
//! private page copies, sealed into fresh pids with a fresh page map. The
//! cycle writes those pages with its page batch, publishes the map root in the
//! manifest, then [`DedupIndex::install_checkpoint`]s: new pids swap in, L0/L1
//! are fixed up, the slot is cleared, and the superseded pids are returned for
//! release. On-disk dedup state is therefore always exactly what the last
//! published manifest names, in step with the refcount ledger and L2P.
//!
//! A put the drain cannot place (cuckoo saturated) is dropped: a future dedup
//! miss. Its apply-time refcount `+1` is deliberately left in place — a bounded
//! over-count (leak, the safe direction). A compensating `-1` would be wrong:
//! later slots' mutations on the same hash were applied against the logical
//! value that still contained the put.
//!
//! # Writers
//!
//! Every mutation of the cuckoo tables — checkpoint drains, the resize walker,
//! begin/finish of a resize, the eager standalone wrappers — runs under
//! `ckpt_lock`. The database's sync cycle holds it from
//! [`Self::prepare_checkpoint`] through [`Self::install_checkpoint`] (lock
//! order: `ckpt_lock` before `apply_gate`).
//!
//! # Open
//!
//! `open()` walks L3 once to repopulate the L0 sketch so `lookup` can
//! short-circuit the all-miss path immediately. L1 starts empty.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use parking_lot::{Mutex, MutexGuard, RwLock};

use crate::cache::PageCache;
use crate::ckpt_pool::CheckpointPool;
use crate::dedup_types::{DedupValue, Hash8};
use crate::error::{MetaDbError, Result};
use crate::metrics::DedupPutStageTimings;
use crate::page::Page;
use crate::page_store::PageStore;
use crate::types::{Bfg, Lsn, NULL_PAGE, PageId};

#[cfg(test)]
use super::cuckoo::CuckooPutEntry;
use super::cuckoo::{
    CuckooHash, ENTRIES_PER_BUCKET, PutIfAbsentOutcome, TableCheckpoint, WALK_BATCH_PAGES,
};
use super::{filter_item, fp_of};
use super::l1_cache::{L1HotCache, LookupResult};
use super::sketch::FpSketch;
use super::staging::{DedupStaging, StagedLookup, StagedMutation};

/// Threads for the full table walk that refills L0 at open. The walk is bound
/// by batched page reads, so this mostly sets the device queue depth.
const OPEN_WALK_THREADS: usize = 32;

/// [`DedupIndex::has_room`] limit. Two-choice buckets of 4 hold ~95 % before
/// puts start to fail.
pub const MAX_FILL_PCT: u64 = 85;

/// L0 capacity to use given the on-disk cuckoo bucket count. Mirrors
/// L3 max capacity (`bucket_count × ENTRIES_PER_BUCKET`) so the filter
/// can hold every fingerprint L3 can store without saturating.
fn l0_capacity_for(cuckoo_bucket_count: u64) -> usize {
    (cuckoo_bucket_count as usize).saturating_mul(ENTRIES_PER_BUCKET)
}

/// Put the hash of every entry of `table` into `sketch`. Returns the
/// number of entries.
fn add_table_to_l0(sketch: &FpSketch, table: &CuckooHash, threads: usize) -> Result<u64> {
    let entries = AtomicU64::new(0);
    crate::par::for_each_index(threads, table.walk_batches(), |batch| {
        let mut items = Vec::new();
        table.visit_batch(batch, &mut |hash, _| {
            items.push(filter_item(&hash));
            Ok(())
        })?;
        sketch.insert_many(&items);
        entries.fetch_add(items.len() as u64, Ordering::Relaxed);
        Ok(())
    })?;
    Ok(entries.into_inner())
}

/// The swappable core of the dedup index: the L0 fingerprint filter plus the
/// active cuckoo table (`new`) and, during an online modulus resize, the OLD
/// (frozen) table being drained into it. Guarded by a single `RwLock` so a
/// resize can re-point all three atomically while readers see a consistent
/// triple. Reads clone the `Arc`s under a brief read guard and then operate on
/// the cuckoo's own per-page shard locks — so this lock is uncontended on the
/// hot path (it is written only at grow/swap).
struct DedupState {
    /// L0 fingerprint filter, sized for `new`'s bucket count.
    sketch: Arc<FpSketch>,
    /// The active (current / largest) cuckoo table. Every live put targets it.
    new: Arc<CuckooHash>,
    /// The OLD (smaller, frozen) table during a resize; `None` in steady state.
    old: Option<Arc<CuckooHash>>,
    /// Every entry on OLD's pages below this one was seen in NEW, so the walker
    /// may start here. In memory only: the walk at open finds it again.
    copied_pages: usize,
    /// The walker has been on OLD's pages below this one: what is there is in
    /// NEW too, and counted there.
    walked_pages: usize,
}

impl DedupState {
    /// Entries in both tables, each once. OLD's are spread evenly over its pages.
    fn approx_len(&self) -> u64 {
        let only_in_old = self.old.as_ref().map_or(0, |old| {
            let pages = old.page_count().max(1) as u64;
            let left = pages.saturating_sub(self.walked_pages as u64);
            (old.approx_len() * left).div_ceil(pages)
        });
        self.new.approx_len() + only_in_old
    }
}

/// The hashes in a table, to ask for each hash of another table of the same
/// size whether it is one of them. 8 bytes per entry, for the time of a walk.
struct HashList(Vec<Vec<u64>>);

impl HashList {
    const PARTS: usize = 4096;

    fn part(hash: &Hash8) -> (usize, u64) {
        let hash = u64::from_be_bytes(*hash);
        ((hash >> 52) as usize, hash)
    }

    fn contains(&self, hash: &Hash8) -> bool {
        let (part, hash) = Self::part(hash);
        self.0[part].binary_search(&hash).is_ok()
    }
}

/// Proof that the caller holds the dedup checkpoint lock.
pub(crate) type CkptGuard<'a> = MutexGuard<'a, ()>;

/// One BFG's (or, threads-off, every slot's) staged mutations drained into
/// sealed pages. See the module doc for the lifecycle.
pub(crate) struct DedupCheckpoint {
    slots: Vec<usize>,
    drained: Vec<(Hash8, StagedMutation)>,
    new: TableCheckpoint,
    old: Option<TableCheckpoint>,
    placed: Vec<(Hash8, DedupValue)>,
    removed: Vec<Hash8>,
    dropped: Vec<Hash8>,
}

impl DedupCheckpoint {
    /// Nothing drained and no map to rewrite: the cycle may skip publishing
    /// on dedup's account.
    pub(crate) fn is_noop(&self) -> bool {
        self.drained.is_empty()
            && self.new.is_noop()
            && self.old.as_ref().is_none_or(|old| old.is_noop())
    }

    pub(crate) fn drained_entries(&self) -> usize {
        self.drained.len()
    }

    pub(crate) fn dropped_entries(&self) -> usize {
        self.dropped.len()
    }

    /// Fresh pages to write (and sync) before the manifest naming
    /// [`Self::new_root`] / [`Self::old_root`] is published.
    pub(crate) fn append_sealed_pages(&self, out: &mut Vec<(PageId, Arc<Page>)>) {
        self.new.append_sealed_pages(out);
        if let Some(old) = &self.old {
            old.append_sealed_pages(out);
        }
    }

    /// Manifest `dedup_index_shard_heads[0][0]` after this checkpoint.
    pub(crate) fn new_root(&self) -> PageId {
        self.new.root()
    }

    /// Manifest `dedup_migration_old_head` after this checkpoint.
    pub(crate) fn old_root(&self) -> PageId {
        self.old.as_ref().map_or(NULL_PAGE, |old| old.root())
    }
}

pub struct DedupIndex {
    state: RwLock<DedupState>,
    l1: L1HotCache,
    /// Odd while an install swaps pages + fixes L1. A reader warms L1 with a
    /// value read from L3 only if the epoch was even and unchanged across the
    /// read, so a page read before an install can never park its stale value
    /// in L1 after the install.
    l1_epoch: AtomicU64,
    /// Page store / cache, retained so [`DedupIndex::begin_grow`] can allocate
    /// the larger cuckoo table on demand.
    page_store: Arc<PageStore>,
    page_cache: Arc<PageCache>,
    /// BFG-slotted pending mutations (always on).
    staging: DedupStaging,
    /// Serialises every writer of the cuckoo tables (module doc).
    ckpt_lock: Mutex<()>,
}

impl DedupIndex {
    /// Build a fresh dedup index. `bucket_count` sizes the on-disk
    /// cuckoo table; pick `entries_target / (4 × load_factor_target)`.
    /// `l1_capacity` is the maximum number of `(fp → hash, value)` entries
    /// kept in the in-memory L1 LRU.
    pub fn create(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        bucket_count: u64,
        l1_capacity: usize,
        seed1: u64,
        seed2: u64,
        staging_shards: usize,
    ) -> Result<Self> {
        let cuckoo = CuckooHash::create(
            page_store.clone(),
            page_cache.clone(),
            bucket_count,
            seed1,
            seed2,
        )?;
        let l0_capacity = l0_capacity_for(cuckoo.bucket_count());
        Ok(Self::with_state(
            page_store,
            page_cache,
            DedupState {
                sketch: Arc::new(FpSketch::with_capacity(l0_capacity)),
                new: Arc::new(cuckoo),
                old: None,
                copied_pages: 0,
                walked_pages: 0,
            },
            l1_capacity,
            staging_shards,
        ))
    }

    fn with_state(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        state: DedupState,
        l1_capacity: usize,
        staging_shards: usize,
    ) -> Self {
        Self {
            state: RwLock::new(state),
            l1: L1HotCache::new(l1_capacity),
            l1_epoch: AtomicU64::new(0),
            page_store,
            page_cache,
            staging: DedupStaging::new(staging_shards),
            ckpt_lock: Mutex::new(()),
        }
    }

    /// Reopen at `meta_page_id` (recorded in the manifest). Walks L3
    /// once to repopulate L0; L1 starts empty.
    pub fn open(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        meta_page_id: PageId,
        l1_capacity: usize,
        staging_shards: usize,
    ) -> Result<Self> {
        let cuckoo = CuckooHash::open(page_store.clone(), page_cache.clone(), meta_page_id)?;
        // Size L0 to mirror the on-disk cuckoo capacity rather than the
        // current load (the filter cannot grow once allocated).
        let sketch = Arc::new(FpSketch::with_capacity(l0_capacity_for(
            cuckoo.bucket_count(),
        )));
        let me = Self::with_state(
            page_store,
            page_cache,
            DedupState {
                sketch,
                new: Arc::new(cuckoo),
                old: None,
                copied_pages: 0,
                walked_pages: 0,
            },
            l1_capacity,
            staging_shards,
        );
        me.rebuild_l0_from_l3()?;
        Ok(me)
    }

    /// Reopen mid-resize (crash recovery): open BOTH the NEW (active) table at
    /// `new_meta_pid` and the OLD (frozen) table at `old_meta_pid`, size L0 for
    /// the NEW capacity + reseed from the union, and resume in the Growing
    /// phase. The migration walker re-walks OLD from page 0 (idempotent
    /// put-if-absent), so a partially-migrated NEW is finished without loss.
    pub fn open_growing(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        new_meta_pid: PageId,
        old_meta_pid: PageId,
        l1_capacity: usize,
        staging_shards: usize,
    ) -> Result<Self> {
        let new_table = CuckooHash::open(page_store.clone(), page_cache.clone(), new_meta_pid)?;
        let old_table = CuckooHash::open(page_store.clone(), page_cache.clone(), old_meta_pid)?;
        let sketch = Arc::new(FpSketch::with_capacity(l0_capacity_for(
            new_table.bucket_count(),
        )));
        let me = Self::with_state(
            page_store,
            page_cache,
            DedupState {
                sketch,
                new: Arc::new(new_table),
                old: Some(Arc::new(old_table)),
                copied_pages: 0,
                walked_pages: 0,
            },
            l1_capacity,
            staging_shards,
        );
        me.rebuild_l0_from_l3()?; // unions NEW + OLD fingerprints
        Ok(me)
    }

    /// Snapshot the current `(sketch, new, old)` triple under a brief read
    /// guard, cloning the `Arc`s so the caller operates without holding the
    /// state lock.
    fn snapshot(&self) -> (Arc<FpSketch>, Arc<CuckooHash>, Option<Arc<CuckooHash>>) {
        let st = self.state.read();
        (st.sketch.clone(), st.new.clone(), st.old.clone())
    }

    fn rebuild_l0_from_l3(&self) -> Result<()> {
        let (sketch, new, old) = self.snapshot();
        for table in std::iter::once(&new).chain(&old) {
            table.set_len(add_table_to_l0(&sketch, table, OPEN_WALK_THREADS)?);
        }
        Ok(())
    }

    /// Take the writer lock (see the module doc).
    pub(crate) fn ckpt_lock(&self) -> CkptGuard<'_> {
        self.ckpt_lock.lock()
    }

    /// Head of the ACTIVE (NEW) cuckoo table as the published manifest names
    /// it — `dedup_index_shard_heads[0][0]`.
    pub fn meta_page_id(&self) -> PageId {
        self.state.read().new.meta_page_id()
    }

    /// Head of the OLD (frozen) cuckoo table during a resize, or `None` in
    /// steady state — `dedup_migration_old_head`.
    pub fn old_meta_page_id(&self) -> Option<PageId> {
        self.state.read().old.as_ref().map(|o| o.meta_page_id())
    }

    /// Whether an online modulus resize is in progress (phase = Growing).
    pub fn is_growing(&self) -> bool {
        self.state.read().old.is_some()
    }

    /// Bucket count (modulus) of the ACTIVE (NEW) table.
    pub fn bucket_count(&self) -> u64 {
        self.state.read().new.bucket_count()
    }

    /// Hash seeds of the ACTIVE table, so a resize can build the larger table
    /// with the same seeds.
    pub fn current_seeds(&self) -> (u64, u64) {
        self.state.read().new.seeds()
    }

    fn warm_l1(&self, epoch: u64, fp: u32, hash: Hash8, value: DedupValue) {
        if epoch & 1 == 0 && self.l1_epoch.load(Ordering::Acquire) == epoch {
            self.l1.put(fp, hash, value);
        }
    }

    /// Single-key lookup. Walks L0 → staging → L1 → L3.
    pub fn get(&self, hash: &Hash8) -> Result<Option<DedupValue>> {
        let fp = fp_of(hash);
        let epoch = self.l1_epoch.load(Ordering::Acquire);
        let (sketch, new, old) = self.snapshot();
        if !sketch.contains(filter_item(hash)) {
            return Ok(None);
        }
        // `stage_put` inserts the fp into L0, so any staged Put passes the L0
        // gate above and is observed here.
        match self.staging.lookup(hash) {
            StagedLookup::Present(value) => return Ok(Some(value)),
            StagedLookup::Tombstone => return Ok(None),
            StagedLookup::Absent => {}
        }
        if let LookupResult::Hit(value) = self.l1.lookup(fp, hash) {
            return Ok(Some(value));
        }
        // NEW then OLD: NEW is always ≥ as fresh (all live puts target it).
        if let Some(value) = new.get(hash)? {
            self.warm_l1(epoch, fp, *hash, value);
            return Ok(Some(value));
        }
        if let Some(old) = &old
            && let Some(value) = old.get(hash)?
        {
            self.warm_l1(epoch, fp, *hash, value);
            return Ok(Some(value));
        }
        Ok(None)
    }

    /// Batched lookup. Output order matches input order.
    pub fn multi_get(&self, hashes: &[Hash8]) -> Result<Vec<Option<DedupValue>>> {
        if hashes.is_empty() {
            return Ok(Vec::new());
        }
        let epoch = self.l1_epoch.load(Ordering::Acquire);
        let items: Vec<u64> = hashes.iter().map(filter_item).collect();
        let (sketch, new, old) = self.snapshot();
        let in_l0 = sketch.contains_batch(&items);

        let mut out: Vec<Option<DedupValue>> = vec![None; hashes.len()];
        let mut l1_pairs: Vec<(u32, Hash8)> = Vec::new();
        let mut l1_indices: Vec<usize> = Vec::new();
        for (i, &alive) in in_l0.iter().enumerate() {
            if !alive {
                continue;
            }
            match self.staging.lookup(&hashes[i]) {
                StagedLookup::Present(value) => {
                    out[i] = Some(value);
                    continue;
                }
                StagedLookup::Tombstone => {
                    out[i] = None;
                    continue;
                }
                StagedLookup::Absent => {}
            }
            l1_pairs.push((fp_of(&hashes[i]), hashes[i]));
            l1_indices.push(i);
        }
        let l1_results = self.l1.lookup_batch(&l1_pairs);

        for ((idx, l1_result), pair) in l1_indices.iter().zip(l1_results).zip(l1_pairs.iter()) {
            match l1_result {
                LookupResult::Hit(value) => out[*idx] = Some(value),
                LookupResult::Miss => {
                    let mut found = new.get(&pair.1)?;
                    if found.is_none()
                        && let Some(old) = &old
                    {
                        found = old.get(&pair.1)?;
                    }
                    if let Some(value) = found {
                        self.warm_l1(epoch, pair.0, pair.1, value);
                    }
                    out[*idx] = found;
                }
            }
        }
        Ok(out)
    }

    // ---- apply path: staging ----

    /// Stage a `(hash → value)` put into `bfg`'s slot. Always accepted
    /// (`Ok(true)`): a saturation drop can only happen when the checkpoint
    /// drains the slot (module doc).
    pub fn stage_put(&self, bfg: Bfg, hash: Hash8, value: DedupValue, lsn: Lsn) -> Result<bool> {
        self.staging.merge_put(bfg, hash, value, lsn);
        // Reflect the staged entry in L0 so reads pass the short-circuit and
        // consult staging. L1 is warmed by the install.
        self.state.read().sketch.insert(filter_item(&hash));
        Ok(true)
    }

    /// [`Self::stage_put`] with stage timings.
    pub(crate) fn stage_put_with_metrics(
        &self,
        bfg: Bfg,
        hash: Hash8,
        value: DedupValue,
        lsn: Lsn,
        timings: &mut DedupPutStageTimings,
    ) -> Result<bool> {
        self.staging.merge_put(bfg, hash, value, lsn);
        let started = std::time::Instant::now();
        self.state.read().sketch.insert(filter_item(&hash));
        timings.l0_insert += started.elapsed();
        Ok(true)
    }

    /// Batch stage. Returns the hashes dropped (always empty: drops happen
    /// at drain time).
    pub(crate) fn stage_put_many_with_metrics(
        &self,
        bfg: Bfg,
        entries: &[(Hash8, DedupValue)],
        lsn: Lsn,
        timings: &mut DedupPutStageTimings,
    ) -> Result<Vec<Hash8>> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let sketch = self.state.read().sketch.clone();
        for (hash, value) in entries {
            self.staging.merge_put(bfg, *hash, *value, lsn);
            let started = std::time::Instant::now();
            sketch.insert(filter_item(hash));
            timings.l0_insert += started.elapsed();
        }
        Ok(Vec::new())
    }

    /// Stage a delete (tombstone) into `bfg`'s slot. L0 / L1 are fixed up by
    /// the install, and only if the entry really existed.
    pub fn stage_delete(&self, bfg: Bfg, hash: &Hash8, lsn: Lsn) -> Result<()> {
        self.staging.merge_delete(bfg, *hash, lsn);
        Ok(())
    }

    pub(crate) fn staging_len(&self) -> usize {
        self.staging.total_len()
    }

    #[cfg(test)]
    pub(crate) fn staging_slot_len(&self, slot: usize) -> usize {
        self.staging.slot_len(slot)
    }

    // ---- checkpoint ----

    /// Drain the staging `slots` into a COW checkpoint. Nothing is installed
    /// and staging is untouched: reads keep seeing the slots until
    /// [`Self::install_checkpoint`]. Also folds in a map rewrite when the
    /// resize walker installed pages since the last checkpoint (or a legacy
    /// meta chain still needs migrating).
    pub(crate) fn prepare_checkpoint(
        &self,
        _guard: &CkptGuard<'_>,
        slots: &[usize],
        generation: Lsn,
        pool: Option<&CheckpointPool>,
    ) -> Result<DedupCheckpoint> {
        // Apply in LSN order: deterministic, and on a saturated table the
        // earlier promotes win the free slots, as they did when applied.
        let mut drained = self.staging.collect(slots);
        drained.sort_unstable_by_key(|(hash, m)| (m.lsn(), *hash));
        let (_, new, old) = self.snapshot();
        let mut placed = Vec::new();
        let mut removed = Vec::new();
        let mut dropped = Vec::new();

        let mut new_txn = new.txn();
        let mut old_txn = old.as_ref().map(|old| old.txn());
        new_txn.prefetch(drained.iter().map(|(hash, _)| *hash), pool)?;
        if let Some(txn) = old_txn.as_mut() {
            txn.prefetch(
                drained
                    .iter()
                    .filter(|(_, m)| matches!(m, StagedMutation::Delete { .. }))
                    .map(|(hash, _)| *hash),
                pool,
            )?;
        }
        // Deletes first: they free slots the puts may need.
        for (hash, m) in &drained {
            if let StagedMutation::Delete { .. } = m {
                let in_old = match old_txn.as_mut() {
                    Some(txn) => txn.delete(hash)?,
                    None => false,
                };
                let in_new = new_txn.delete(hash)?;
                if in_old || in_new {
                    removed.push(*hash);
                }
            }
        }
        for (hash, m) in &drained {
            if let StagedMutation::Put { value, .. } = m {
                // During a resize, puts go to NEW without eviction so the
                // walker and the drain can never place two copies of a hash.
                let ok = if old.is_some() {
                    new_txn.put_overwrite(*hash, *value)? != PutIfAbsentOutcome::Dropped
                } else {
                    new_txn.put(*hash, *value)?
                };
                if ok {
                    placed.push((*hash, *value));
                } else {
                    dropped.push(*hash);
                }
            }
        }

        let new_set = new_txn.finish(generation)?;
        let old_set = match old_txn {
            Some(txn) => match txn.finish(generation) {
                Ok(set) => Some(set),
                Err(err) => {
                    new.abort_pages(new_set);
                    return Err(err);
                }
            },
            None => None,
        };
        let new_ckpt = match new.build_checkpoint(new_set, generation) {
            Ok(ckpt) => ckpt,
            Err(err) => {
                if let (Some(old), Some(set)) = (&old, old_set) {
                    old.abort_pages(set);
                }
                return Err(err);
            }
        };
        let old_ckpt = match (&old, old_set) {
            (Some(old), Some(set)) => match old.build_checkpoint(set, generation) {
                Ok(ckpt) => Some(ckpt),
                Err(err) => {
                    new.abort_checkpoint(new_ckpt);
                    return Err(err);
                }
            },
            _ => None,
        };
        if !dropped.is_empty() {
            tracing::warn!(
                dropped = dropped.len(),
                "dedup cuckoo saturated during checkpoint drain; promotes dropped \
                 (their refcount +1 stays: bounded over-count)"
            );
        }
        Ok(DedupCheckpoint {
            slots: slots.to_vec(),
            drained,
            new: new_ckpt,
            old: old_ckpt,
            placed,
            removed,
            dropped,
        })
    }

    /// The pids [`Self::install_checkpoint`] will return for `ckpt`.
    pub(crate) fn checkpoint_superseded(
        &self,
        _guard: &CkptGuard<'_>,
        ckpt: &DedupCheckpoint,
    ) -> Vec<PageId> {
        let (_, new, old) = self.snapshot();
        let mut out = new.checkpoint_superseded(&ckpt.new);
        if let (Some(old), Some(old_ckpt)) = (&old, &ckpt.old) {
            out.extend(old.checkpoint_superseded(old_ckpt));
        }
        out
    }

    /// Install a checkpoint whose manifest is now durable: swap in the new
    /// pages + map, fix L0/L1, clear the drained staging entries. Returns the
    /// pids the published state no longer references, for the caller to free.
    pub(crate) fn install_checkpoint(
        &self,
        _guard: &CkptGuard<'_>,
        ckpt: DedupCheckpoint,
    ) -> Vec<PageId> {
        let (sketch, new, old) = self.snapshot();
        self.l1_epoch.fetch_add(1, Ordering::AcqRel);
        let DedupCheckpoint {
            slots,
            drained,
            new: new_ckpt,
            old: old_ckpt,
            placed,
            removed,
            dropped,
        } = ckpt;
        let mut freed = new.install_checkpoint(new_ckpt);
        if let (Some(old), Some(old_ckpt)) = (&old, old_ckpt) {
            freed.extend(old.install_checkpoint(old_ckpt));
        }
        for hash in &removed {
            let fp = fp_of(hash);
            sketch.remove(filter_item(hash));
            self.l1.evict(fp);
        }
        for hash in &dropped {
            self.l1.evict(fp_of(hash));
        }
        for (hash, value) in &placed {
            self.l1.put(fp_of(hash), *hash, *value);
        }
        self.staging.clear_exact(&slots, &drained);
        self.l1_epoch.fetch_add(1, Ordering::AcqRel);
        freed
    }

    /// Discard a checkpoint that will not be published. Staging still holds
    /// its mutations (the next attempt re-drains them).
    pub(crate) fn abort_checkpoint(&self, _guard: &CkptGuard<'_>, ckpt: DedupCheckpoint) {
        let (_, new, old) = self.snapshot();
        new.abort_checkpoint(ckpt.new);
        if let (Some(old), Some(old_ckpt)) = (&old, ckpt.old) {
            old.abort_checkpoint(old_ckpt);
        }
    }

    // ---- eager standalone mutation (tests / tools; bypasses staging) ----

    /// Eager put for a standalone index: writes + installs immediately, so it
    /// must never be mixed with checkpointed use of the same index.
    pub fn put(&self, hash: Hash8, value: DedupValue, lsn: Lsn) -> Result<()> {
        let _guard = self.ckpt_lock();
        let (sketch, new, old_present) = {
            let st = self.state.read();
            (st.sketch.clone(), st.new.clone(), st.old.is_some())
        };
        let placed = if old_present {
            new.put_overwrite_atomic(hash, value, lsn)?
        } else {
            new.put(hash, value, lsn)?;
            true
        };
        if placed {
            let fp = fp_of(&hash);
            sketch.insert(filter_item(&hash));
            self.l1.put(fp, hash, value);
        }
        Ok(())
    }

    /// Eager batch put (standalone). Returns the hashes dropped on saturation.
    #[cfg(test)]
    pub(crate) fn put_many_with_metrics(
        &self,
        entries: &[(Hash8, DedupValue)],
        lsn: Lsn,
        timings: &mut DedupPutStageTimings,
    ) -> Result<Vec<Hash8>> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let _guard = self.ckpt_lock();
        let (sketch, new, old_present) = {
            let st = self.state.read();
            (st.sketch.clone(), st.new.clone(), st.old.is_some())
        };
        let dropped = if old_present {
            let mut d = Vec::new();
            for (hash, value) in entries {
                if !new.put_overwrite_atomic(*hash, *value, lsn)? {
                    d.push(*hash);
                }
            }
            d
        } else {
            let cuckoo_entries: Vec<CuckooPutEntry> = entries
                .iter()
                .map(|(hash, value)| CuckooPutEntry {
                    hash: *hash,
                    value: *value,
                })
                .collect();
            new.put_many_with_metrics(&cuckoo_entries, lsn, timings)?
        };
        let mut last: HashMap<Hash8, DedupValue> = HashMap::new();
        for (hash, value) in entries {
            last.insert(*hash, *value);
        }
        for (hash, value) in last {
            if dropped.contains(&hash) {
                continue;
            }
            let fp = fp_of(&hash);
            sketch.insert(filter_item(&hash));
            self.l1.put(fp, hash, value);
        }
        Ok(dropped)
    }

    /// Eager delete (standalone). Only updates L0 / L1 when L3 really held
    /// the entry: a slot of L0 may stand for another hash as well, so an
    /// unconditional remove for an absent hash would evict a live sibling.
    pub fn delete(&self, hash: &Hash8, lsn: Lsn) -> Result<()> {
        let _guard = self.ckpt_lock();
        let (sketch, new, old) = self.snapshot();
        let removed_old = match &old {
            Some(old) => old.delete(hash, lsn)?,
            None => false,
        };
        let removed_new = new.delete(hash, lsn)?;
        if removed_old || removed_new {
            let fp = fp_of(hash);
            sketch.remove(filter_item(hash));
            self.l1.evict(fp);
        }
        Ok(())
    }

    /// Write both tables' page maps now (standalone indexes only — a
    /// database publishes maps through its checkpoints).
    #[cfg(test)]
    pub(crate) fn write_maps_standalone(&self) -> Result<()> {
        let _guard = self.ckpt_lock();
        let (_, new, old) = self.snapshot();
        new.write_map_standalone()?;
        if let Some(old) = &old {
            old.write_map_standalone()?;
        }
        Ok(())
    }

    // ---- scans ----

    /// Visit exactly what [`Self::iter`] returns, on up to `threads` threads
    /// and without materialising it. For a walk with no concurrent mutation
    /// (onyx's allocator rebuild at open).
    pub fn for_each_parallel<F>(&self, threads: usize, visit: F) -> Result<()>
    where
        F: Fn(Hash8, DedupValue) -> Result<()> + Sync,
    {
        let (_, new, old) = self.snapshot();
        let staged = self.staging.snapshot_all();
        let copied: Option<Vec<Mutex<Vec<u64>>>> = old.as_ref().map(|_| {
            let room = new.approx_len() as usize / HashList::PARTS * 9 / 8;
            (0..HashList::PARTS).map(|_| Mutex::new(Vec::with_capacity(room))).collect()
        });
        new.for_each_parallel(threads, |hash, value| {
            if let Some(copied) = &copied {
                let (part, key) = HashList::part(&hash);
                copied[part].lock().push(key);
            }
            if staged.contains_key(&hash) {
                return Ok(());
            }
            visit(hash, value)
        })?;
        if let (Some(old), Some(copied)) = (&old, copied) {
            crate::par::for_each_index(threads, copied.len(), |part| {
                copied[part].lock().sort_unstable();
                Ok(())
            })?;
            let copied = HashList(copied.into_iter().map(Mutex::into_inner).collect());
            // Looking each one up in NEW took minutes for 200 M entries.
            let first_open = AtomicUsize::new(old.walk_batches());
            crate::par::for_each_index(threads, old.walk_batches(), |batch| {
                let mut open = false;
                old.visit_batch(batch, &mut |hash, value| {
                    if copied.contains(&hash) {
                        return Ok(());
                    }
                    open = true;
                    if staged.contains_key(&hash) {
                        return Ok(());
                    }
                    visit(hash, value)
                })?;
                if open {
                    first_open.fetch_min(batch, Ordering::Relaxed);
                }
                Ok(())
            })?;
            self.note_copied(old, first_open.into_inner() * WALK_BATCH_PAGES);
        }
        for (hash, mutation) in staged {
            if let StagedMutation::Put { value, .. } = mutation {
                visit(hash, value)?;
            }
        }
        Ok(())
    }

    /// The first `pages` of OLD have nothing left to copy.
    fn note_copied(&self, old: &Arc<CuckooHash>, pages: usize) {
        let mut st = self.state.write();
        if st.old.as_ref().is_some_and(|now| Arc::ptr_eq(now, old)) {
            st.copied_pages = st.copied_pages.max(pages.min(old.page_count()));
            st.walked_pages = st.walked_pages.max(st.copied_pages);
            tracing::info!(
                copied_pages = st.copied_pages,
                pages = old.page_count(),
                "metadb dedup resize: continues where the walk found the first entry to copy"
            );
        }
    }

    /// Number of steps a lap with [`Self::visit_lap_step`] takes now.
    pub fn lap_steps(&self) -> usize {
        self.snapshot().1.walk_batches()
    }

    /// Visit the entries on one step's 256 consecutive pages, for background
    /// laps over an index too large to list: one read request, and past the page
    /// cache.
    ///
    /// Shows the active table as of the last checkpoint. An entry staged since,
    /// or not yet migrated by a running resize, turns up in a later lap; one
    /// deleted since is still shown.
    pub fn visit_lap_step(&self, step: usize, mut visit: impl FnMut(Hash8, DedupValue)) -> Result<()> {
        self.snapshot()
            .1
            .visit_batch_uncached(step, &mut |hash, value| {
                visit(hash, value);
                Ok(())
            })
    }

    /// Whether the table can take more entries without risking a drop. A put
    /// that finds no slot is dropped at the checkpoint, long after its commit
    /// raised the block's refcount, and then that block can never be freed; so
    /// callers stop adding while eviction chains are still short.
    pub fn has_room(&self) -> bool {
        self.approx_len() + self.staging_len() as u64 <= self.slots() * MAX_FILL_PCT / 100
    }

    fn slots(&self) -> u64 {
        self.bucket_count() * ENTRIES_PER_BUCKET as u64
    }

    /// Every live `(hash, value)` of the LOGICAL index: OLD ∪ NEW (NEW wins)
    /// with every staged mutation applied on top.
    pub fn iter(&self) -> Result<Vec<(Hash8, DedupValue)>> {
        let (_, new, old) = self.snapshot();
        let mut map: HashMap<Hash8, DedupValue> = HashMap::new();
        if let Some(old) = &old {
            for (hash, value) in old.iter()? {
                map.insert(hash, value);
            }
        }
        for (hash, value) in new.iter()? {
            map.insert(hash, value);
        }
        for (hash, m) in self.staging.snapshot_all() {
            match m {
                StagedMutation::Put { value, .. } => {
                    map.insert(hash, value);
                }
                StagedMutation::Delete { .. } => {
                    map.remove(&hash);
                }
            }
        }
        Ok(map.into_iter().collect())
    }

    /// Resumable, bounded scan over the on-disk cuckoo forward index — see
    /// [`CuckooHash::scan_from`]. Returns up to `limit` live `(hash, value)`
    /// pairs from cursor `(page_idx, slot)`, the resume cursor, and a
    /// `wrapped` flag (full pass completed).
    ///
    /// Unlike [`Self::iter`] this does NOT overlay staged mutations (a
    /// page-range scan cannot locate them): callers see the last checkpointed
    /// state. That suffices for the orphan-reclaim sweep, whose correctness
    /// rests on the onyx Gate-2 confirm + guarded delete, not completeness.
    pub fn scan_from(
        &self,
        page_idx: usize,
        slot: usize,
        limit: usize,
    ) -> Result<(Vec<(Hash8, DedupValue)>, usize, usize, bool)> {
        // ACTIVE (NEW) table only; OLD-only entries surface once migrated.
        self.state.read().new.scan_from(page_idx, slot, limit)
    }

    /// Every allocated data page id (verifier / prewarm) — union of both
    /// tables during a resize.
    pub fn data_page_ids(&self) -> Vec<PageId> {
        let (_, new, old) = self.snapshot();
        let mut ids = new.data_page_ids();
        if let Some(old) = &old {
            ids.extend(old.data_page_ids());
        }
        ids
    }

    /// Highest page id the dedup index physically references, across both
    /// tables during a resize.
    pub fn max_referenced_page_id(&self) -> PageId {
        let (_, new, old) = self.snapshot();
        let mut max = new.max_referenced_page_id();
        if let Some(old) = &old {
            max = max.max(old.max_referenced_page_id());
        }
        max
    }

    /// Every page id the dedup index physically references (maps / legacy
    /// chains, data pages, pids awaiting release), across both tables during
    /// a resize. The device-path open removes these from the persisted
    /// free-list bitmap so `allocate()` never re-hands a live dedup page.
    pub fn referenced_page_ids(&self) -> Vec<PageId> {
        let (_, new, old) = self.snapshot();
        let mut ids = new.referenced_page_ids();
        if let Some(old) = &old {
            ids.extend(old.referenced_page_ids());
        }
        ids
    }

    /// Approximate live entry count, during a resize what NEW will have at its end.
    pub fn approx_len(&self) -> u64 {
        self.state.read().approx_len()
    }

    pub fn recount(&self) -> Result<u64> {
        let (_, new, old) = self.snapshot();
        let mut n = new.recount()?;
        if let Some(old) = &old {
            n += old.recount()?;
        }
        Ok(n)
    }

    // ---- online modulus resize (incremental two-table migration) ----
    //
    // begin_grow / migrate_step / finish_swap implement the Elastic-Cuckoo
    // style resize, all under `ckpt_lock`. The Single→Growing and
    // Growing→Single transitions are made durable by the caller with a
    // dedup-phase manifest commit (`Db::dedup_resize_*`).

    /// Enter the Growing phase: allocate a fresh table with `new_bucket_count`
    /// buckets (must exceed the current modulus) and demote the current table
    /// to OLD (insert-frozen). The new (empty) table's map is written so its
    /// head is durable before the caller records it in the manifest. Errors if
    /// already Growing.
    pub(crate) fn begin_grow(
        &self,
        _guard: &CkptGuard<'_>,
        new_bucket_count: u64,
        seed1: u64,
        seed2: u64,
    ) -> Result<()> {
        let mut st = self.state.write();
        if st.old.is_some() {
            return Err(MetaDbError::InvalidArgument(
                "dedup online resize already in progress".into(),
            ));
        }
        if new_bucket_count <= st.new.bucket_count() {
            return Err(MetaDbError::InvalidArgument(format!(
                "dedup grow target {new_bucket_count} must exceed current modulus {}",
                st.new.bucket_count(),
            )));
        }
        let new_table = CuckooHash::create(
            self.page_store.clone(),
            self.page_cache.clone(),
            new_bucket_count,
            seed1,
            seed2,
        )?;
        let demoted = st.new.clone();
        st.old = Some(demoted);
        st.copied_pages = 0;
        st.walked_pages = 0;
        st.new = Arc::new(new_table);
        // Deliberately KEEP the existing sketch: it covers OLD's fingerprints
        // and the front end keeps inserting NEW's, so reads stay correct (a
        // cuckoo filter never false-negatives; a saturated one degrades to
        // contains()==true). `reseed_l0_after_grow` rebuilds a NEW-capacity
        // sketch off the apply gate to restore the false-positive rate.
        Ok(())
    }

    /// Rebuild the L0 sketch at NEW's capacity from the OLD ∪ NEW fingerprint
    /// union, then install it. Runs off the apply gate; correctness during the
    /// walk is carried by the retained pre-grow sketch (see `begin_grow`).
    /// Staged puts are re-inserted so a staged-only hash stays visible.
    pub(crate) fn reseed_l0_after_grow(&self) -> Result<()> {
        let (new, old) = {
            let st = self.state.read();
            (st.new.clone(), st.old.clone())
        };
        let Some(old) = old else {
            return Ok(()); // resize already finished (or never started)
        };
        let sketch = FpSketch::with_capacity(l0_capacity_for(new.bucket_count()));
        add_table_to_l0(&sketch, &old, 1)?;
        add_table_to_l0(&sketch, &new, 1)?;
        for (hash, m) in self.staging.snapshot_all() {
            if let StagedMutation::Put { .. } = m {
                sketch.insert(filter_item(&hash));
            }
        }
        let mut st = self.state.write();
        if st.old.is_some() {
            st.sketch = Arc::new(sketch);
        }
        Ok(())
    }

    /// Copy up to `max_pages` OLD pages (starting at `start_page`, wrapping)
    /// into NEW (put-if-absent, never overwriting a fresher NEW value). The
    /// copies go to fresh pids installed immediately and join NEW's map at the
    /// next checkpoint; a crash before it loses only idempotent copies: a
    /// reopened walker starts at OLD's page 0, or at the first page that
    /// [`Self::for_each_parallel`] found something to copy on. (A lap takes
    /// hours; starting over at each restart, it might never end.)
    pub(crate) fn migrate_step(
        &self,
        start_page: usize,
        max_pages: usize,
        lsn: Lsn,
    ) -> Result<MigrateStepStats> {
        let _guard = self.ckpt_lock();
        let (new, old, copied_pages) = {
            let st = self.state.read();
            (st.new.clone(), st.old.clone(), st.copied_pages)
        };
        let Some(old) = old else {
            return Ok(MigrateStepStats {
                growing: false,
                next_page: 0,
                wrapped: true,
                ..MigrateStepStats::default()
            });
        };
        let page_count = old.page_count();
        if copied_pages >= page_count || max_pages == 0 {
            return Ok(MigrateStepStats {
                growing: true,
                next_page: 0,
                wrapped: true,
                ..MigrateStepStats::default()
            });
        }
        let mut pi = if start_page >= page_count {
            copied_pages
        } else {
            start_page.max(copied_pages)
        };
        let begin = pi;
        let mut acc = MigrateStepStats {
            growing: true,
            ..MigrateStepStats::default()
        };
        let mut wrapped = false;
        let mut txn = new.txn();
        for _ in 0..max_pages {
            let entries = old.page_entries(pi)?;
            txn.prefetch(entries.iter().map(|(hash, _)| *hash), None)?;
            for (hash, value) in entries {
                match txn.put_if_absent(hash, value)? {
                    PutIfAbsentOutcome::Inserted => acc.inserted += 1,
                    PutIfAbsentOutcome::AlreadyPresent => acc.already_present += 1,
                    PutIfAbsentOutcome::Dropped => acc.dropped += 1,
                }
            }
            pi += 1;
            if pi >= page_count {
                pi = 0;
                wrapped = true;
                break;
            }
        }
        let set = txn.finish(lsn)?;
        if !set.is_empty() {
            let mut sealed = Vec::new();
            set.append_sealed_pages(&mut sealed);
            if let Err(err) = self.page_store.write_sealed_page_runs(sealed) {
                new.abort_pages(set);
                return Err(err);
            }
            new.install_pages(set);
        }
        let mut st = self.state.write();
        if begin <= st.walked_pages {
            let end = if wrapped { page_count } else { pi };
            st.walked_pages = st.walked_pages.max(end);
        }
        drop(st);
        acc.next_page = pi;
        acc.wrapped = wrapped;
        Ok(acc)
    }

    /// Complete the resize: drop the OLD table and return its physically
    /// referenced page ids for the caller to free AFTER the swap-to-Single
    /// manifest is durable. Refuses while NEW still has walker copies not yet
    /// covered by a published map (the caller checkpoints first). Returns an
    /// empty vec if not Growing.
    pub(crate) fn finish_swap(&self, _guard: &CkptGuard<'_>) -> Result<Vec<PageId>> {
        let mut st = self.state.write();
        let Some(old) = st.old.as_ref() else {
            return Ok(Vec::new());
        };
        if st.new.map_needs_write() || old.map_needs_write() {
            return Err(MetaDbError::InvalidArgument(
                "dedup resize finish: tables carry unpublished changes; checkpoint first".into(),
            ));
        }
        let old = st.old.take().expect("checked above");
        drop(st);
        Ok(old.referenced_page_ids())
    }

    /// Standalone-index variant of [`Self::finish_swap`] (tests): writes the
    /// maps first so the precondition holds.
    #[cfg(test)]
    pub(crate) fn finish_swap_standalone(&self) -> Result<Vec<PageId>> {
        self.write_maps_standalone()?;
        let guard = self.ckpt_lock();
        self.finish_swap(&guard)
    }

    /// Snapshot of the resize state for `onyx status` and metrics.
    pub fn migration_status(&self) -> DedupMigrationStatus {
        let st = self.state.read();
        DedupMigrationStatus {
            growing: st.old.is_some(),
            new_bucket_count: st.new.bucket_count(),
            old_bucket_count: st.old.as_ref().map(|o| o.bucket_count()).unwrap_or(0),
            new_len: st.new.approx_len(),
            old_len: st.old.as_ref().map(|o| o.approx_len()).unwrap_or(0),
        }
    }

    /// Tier sizes for status / soak metrics.
    pub fn tier_sizes(&self) -> TierSizes {
        let sketch = self.state.read().sketch.clone();
        TierSizes {
            entries: self.approx_len(),
            slots: self.slots(),
            l0_distinct_fps: sketch.len(),
            l0_approx_bytes: sketch.approx_bytes(),
            l1_entries: self.l1.len(),
        }
    }

    pub fn tier_sizes_best_effort(&self) -> TierSizes {
        let mut sizes = TierSizes {
            l1_entries: self.l1.try_len().unwrap_or(0),
            ..TierSizes::default()
        };
        if let Some(st) = self.state.try_read() {
            sizes.entries = st.approx_len();
            sizes.slots = st.new.bucket_count() * ENTRIES_PER_BUCKET as u64;
            let sketch = st.sketch.clone();
            drop(st);
            sizes.l0_distinct_fps = sketch.try_len().unwrap_or(0);
            sizes.l0_approx_bytes = sketch.try_approx_bytes().unwrap_or(0);
        }
        sizes
    }
}

/// Progress of one [`DedupIndex::migrate_step`] call.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MigrateStepStats {
    /// False when not Growing (nothing to migrate).
    pub growing: bool,
    /// Entries newly copied into NEW this step.
    pub inserted: u64,
    /// Entries already present in NEW (fresher front-end write, or re-walk).
    pub already_present: u64,
    /// Entries dropped on NEW saturation (unreachable at provisioned load).
    pub dropped: u64,
    /// OLD page cursor to resume from next call.
    pub next_page: usize,
    /// True when this step completed a full pass over OLD.
    pub wrapped: bool,
}

/// Online-resize status for `onyx status` / metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DedupMigrationStatus {
    pub growing: bool,
    pub new_bucket_count: u64,
    pub old_bucket_count: u64,
    pub new_len: u64,
    pub old_len: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct TierSizes {
    /// Entries in the table, and how many it has slots for. No more are taken
    /// from [`MAX_FILL_PCT`] of that on ([`DedupIndex::has_room`]).
    pub entries: u64,
    pub slots: u64,
    pub l0_distinct_fps: usize,
    pub l0_approx_bytes: usize,
    pub l1_entries: usize,
}

#[cfg(test)]
mod tests;
