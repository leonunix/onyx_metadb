use super::chunked::{ChunksDone, StepDone, StepTimes};
use super::*;
use crate::paged::format::{GROUP_SHIFT, leaf_for_each_at, leaf_for_each_unit};
use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

const MULTI_GET_STACK_INDICES: usize = 64;
/// Widest range whose LBAs [`Db::l2p_buffer_overlay`] enumerates and probes;
/// a wider one iterates the buffer slots instead.
const OVERLAY_PROBE_MAX_LBAS: u64 = 1 << 16;

/// Runtime arm switch for `multi_get`'s L2P buffer probe. `true` is the
/// shipped behaviour: one [`L2pBuffer::lookup_indices_into`] per shard batch
/// (each live slot locked once). `false` restores the per-LBA
/// `lookup_for_open_bfg` walk.
///
/// Read per call rather than captured at open, so the A/B alternates inside
/// ONE process (onyx IPC `metadb-read-batch`).
///
/// nvme-box 2026-10-09, QD256 randrw 70/30, same-engine perf bracket: the ublk
/// io workers' buffer probe went from 0.44 CPU (`lookup_for_open_bfg`, 65 % on
/// its two `lock` instructions) to 0.06 (`lookup_indices_into`); end to end
/// inside the A/B's noise, no regression.
///
/// [`L2pBuffer::lookup_indices_into`]: crate::db::l2p_buffer::L2pBuffer::lookup_indices_into
static READ_BATCH_ENABLED: AtomicBool = AtomicBool::new(true);
static READ_BATCH_LOOKUPS: AtomicU64 = AtomicU64::new(0);
static READ_SCALAR_LOOKUPS: AtomicU64 = AtomicU64::new(0);

/// Process-wide `multi_get` buffer-probe counters — the knob's self-proof.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadBatchStats {
    pub enabled: bool,
    /// Shard batches probed with one lock per slot.
    pub batched: u64,
    /// Shard batches probed LBA by LBA.
    pub scalar: u64,
}

pub fn read_batch_enabled() -> bool {
    #[cfg(test)]
    if let Some(forced) = TEST_FORCE_READ_BATCH.with(|f| f.get()) {
        return forced;
    }
    READ_BATCH_ENABLED.load(Ordering::Relaxed)
}

// Per-thread arm for unit tests, so a test comparing both arms cannot flip the
// process-wide knob under a test running next to it.
#[cfg(test)]
thread_local! {
    pub(crate) static TEST_FORCE_READ_BATCH: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

// Called between the steps of a scan by this thread, for a test to do something meanwhile.
#[cfg(test)]
thread_local! {
    pub(crate) static TEST_SCAN_STEP: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn test_scan_step() {
    TEST_SCAN_STEP.with_borrow_mut(|step| step.iter_mut().for_each(|step| step()));
}

pub fn set_read_batch_enabled(enabled: bool) {
    READ_BATCH_ENABLED.store(enabled, Ordering::Relaxed);
}

pub fn read_batch_stats() -> ReadBatchStats {
    ReadBatchStats {
        enabled: read_batch_enabled(),
        batched: READ_BATCH_LOOKUPS.load(Ordering::Relaxed),
        scalar: READ_SCALAR_LOOKUPS.load(Ordering::Relaxed),
    }
}

pub(super) struct ActiveShardRead<'a> {
    shard: &'a L2pShard,
}

impl Drop for ActiveShardRead<'_> {
    fn drop(&mut self) {
        self.shard.active_readers.fetch_sub(1, Ordering::Release);
    }
}

pub(super) fn acquire_l2p_read_view(shard: &L2pShard) -> (Arc<crate::paged::ReadView>, ActiveShardRead<'_>) {
    let guard = shard.read_view.read();
    shard.active_readers.fetch_add(1, Ordering::AcqRel);
    let view = guard.clone();
    drop(guard);
    (view, ActiveShardRead { shard })
}

fn range_start_inclusive(range: &OwnedRange) -> u64 {
    match range.start_bound() {
        Bound::Included(&v) => v,
        Bound::Excluded(&v) => v.saturating_add(1),
        Bound::Unbounded => 0,
    }
}

fn range_end_exclusive(range: &OwnedRange) -> Option<u64> {
    match range.end_bound() {
        Bound::Included(&v) => Some(v.saturating_add(1)),
        Bound::Excluded(&v) => Some(v),
        Bound::Unbounded => None,
    }
}

pub(super) fn l2p_shards_for_range(shards: &[L2pShard], range: &OwnedRange) -> Vec<usize> {
    if shards.len() <= 1 {
        return (0..shards.len()).collect();
    }

    let Some(end_exclusive) = range_end_exclusive(range) else {
        return (0..shards.len()).collect();
    };
    let start = range_start_inclusive(range);
    if start >= end_exclusive {
        return Vec::new();
    }

    // Each shard has one group in every `shards.len()`.
    let groups = start >> GROUP_SHIFT..=(end_exclusive - 1) >> GROUP_SHIFT;
    if groups.end() - groups.start() >= 2 * shards.len() as u64 {
        return (0..shards.len()).collect();
    }
    let mut out: Vec<usize> =
        groups.map(|group| shard_for_key_l2p(shards, group << GROUP_SHIFT)).collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// Shard `sid`'s L2P-buffer state over `range` for one who may see BFG
/// `open_bfg` and older; see [`Db::l2p_buffer_overlay`].
pub(super) fn l2p_buffer_overlay(
    volume: &Volume,
    sid: usize,
    range: &OwnedRange,
    open_bfg: crate::types::Bfg,
) -> std::collections::HashMap<Lba, Option<L2pValue>> {
    let mut out = std::collections::HashMap::new();
    let shard = &volume.shards[sid];
    if !shard.use_buffer {
        return out;
    }
    let start = range_start_inclusive(range);
    match range_end_exclusive(range) {
        Some(end) if end <= start => {}
        Some(end) if end - start <= OVERLAY_PROBE_MAX_LBAS => {
            // Whole groups route to one shard: keep those `sid` owns.
            let mut lbas = Vec::new();
            let mut lba = start;
            while lba < end {
                let stop = (((lba >> GROUP_SHIFT) + 1) << GROUP_SHIFT).min(end);
                if shard_for_key_l2p(&volume.shards, lba) == sid {
                    lbas.extend(lba..stop);
                }
                lba = stop;
            }
            if !lbas.is_empty() {
                shard
                    .l2p_buffer
                    .collect_for_open_bfg(open_bfg, &lbas, &mut out);
            }
        }
        _ => shard.l2p_buffer.collect_matching_for_open_bfg(
            open_bfg,
            |lba| range.contains(&lba),
            &mut out,
        ),
    }
    out
}

/// Page ids a walk has been to, one bit each.
pub(super) struct SeenPages(Vec<AtomicU64>);

impl SeenPages {
    pub(super) fn new(high_water: PageId) -> Self {
        let words = (high_water / 64 + 1) as usize;
        Self((0..words).map(|_| AtomicU64::new(0)).collect())
    }

    /// `true` the first time. A page allocated after the walk began has no bit
    /// and always counts as new.
    pub(super) fn insert(&self, pid: PageId) -> bool {
        let bit = 1 << (pid % 64);
        self.0
            .get((pid / 64) as usize)
            .is_none_or(|word| word.fetch_or(bit, Ordering::Relaxed) & bit == 0)
    }
}

impl Db {
    // -------- tree operations --------------------------------------------

    /// Shard `sid`'s L2P-buffer state over `range`: committed mappings
    /// (`Some`) and deletions (`None`) its published read view may not carry
    /// yet — they reach the view only when their BFG folds, which can be the
    /// 30 s roll timer away. A range read must lay this over the view's walk.
    ///
    /// ⚠ Taken BEFORE the shard's read view, for the reason in
    /// `multi_get_ordered`: bfg-sync publishes the folded view and only then
    /// clears the slot.
    pub(super) fn l2p_buffer_overlay(
        &self,
        volume: &Volume,
        sid: usize,
        range: &OwnedRange,
    ) -> std::collections::HashMap<Lba, Option<L2pValue>> {
        l2p_buffer_overlay(volume, sid, range, self.bfg.open_bfg())
    }

    fn multi_get_ordered(
        &self,
        volume: &Volume,
        lbas: &[Lba],
        order: &[usize],
        out: &mut [Option<L2pValue>],
        pin_wait: Duration,
    ) -> Result<()> {
        let mut start = 0;
        while start < order.len() {
            let sid = shard_for_key_l2p(&volume.shards, lbas[order[start]]);
            let mut end = start + 1;
            while end < order.len() && shard_for_key_l2p(&volume.shards, lbas[order[end]]) == sid {
                end += 1;
            }

            let walk_started = std::time::Instant::now();
            if volume.shards[sid].use_buffer {
                // B2: buffer-first in this shard's batch. Tombstones
                // suppress the tree walk; Present fills in; Absent falls
                // through to a batched tree.multi_get_into on the
                // remaining indices.
                //
                // ⚠ The buffer is consulted BEFORE the read view is taken,
                // as in `get`. bfg-sync publishes the folded view and only
                // then clears the slot, so a view taken first could predate
                // that publish while the slot lookup already sees it empty:
                // the entry would be in neither.
                let buffer = &volume.shards[sid].l2p_buffer;
                // read path uses the LIVE open_bfg snapshot so
                // we walk the newest 3 ring slots; no pinned commit
                // guard here. Re-read per shard's batch — the cost is
                // one atomic load.
                let open_bfg = self.bfg.open_bfg();
                let mut tree_indices: Vec<usize> = Vec::with_capacity(end - start);
                let batched = read_batch_enabled();
                if batched {
                    READ_BATCH_LOOKUPS.fetch_add(1, Ordering::Relaxed);
                    let hits = buffer.lookup_indices_into(
                        open_bfg,
                        lbas,
                        &order[start..end],
                        out,
                        &mut tree_indices,
                    );
                    self.metrics
                        .record_l2p_buffer_lookups(hits as u64, tree_indices.len() as u64);
                } else {
                    READ_SCALAR_LOOKUPS.fetch_add(1, Ordering::Relaxed);
                    for &idx in &order[start..end] {
                        match buffer.lookup_for_open_bfg(open_bfg, lbas[idx]) {
                            crate::db::l2p_buffer::BufferLookup::Present(v) => {
                                out[idx] = Some(v);
                                self.metrics.record_l2p_buffer_lookup_hit();
                            }
                            crate::db::l2p_buffer::BufferLookup::Tombstone => {
                                out[idx] = None;
                                self.metrics.record_l2p_buffer_lookup_hit();
                            }
                            crate::db::l2p_buffer::BufferLookup::Absent => {
                                tree_indices.push(idx);
                                self.metrics.record_l2p_buffer_lookup_miss();
                            }
                        }
                    }
                }
                // Batched: a batch the buffer fully answered never takes
                // the view (its lock, Arc and reader count are shared lines).
                if !batched || !tree_indices.is_empty() {
                    let view_started = std::time::Instant::now();
                    let (view, _active_read) = acquire_l2p_read_view(&volume.shards[sid]);
                    self.metrics
                        .record_l2p_multi_get_view(view_started.elapsed());
                    if !tree_indices.is_empty() {
                        view.multi_get_into(lbas, &tree_indices, out)?;
                    }
                }
            } else {
                let view_started = std::time::Instant::now();
                let (view, _active_read) = acquire_l2p_read_view(&volume.shards[sid]);
                self.metrics
                    .record_l2p_multi_get_view(view_started.elapsed());
                view.multi_get_into(lbas, &order[start..end], out)?;
            }
            let tree_walk = walk_started.elapsed();
            self.metrics.record_l2p_multi_get_tree(tree_walk);
            // `pin_wait` is recorded once per shard so the metric's
            // existing `lock_wait_us / calls` ratio still represents
            // per-shard barrier-acquire latency.
            self.metrics.record_l2p_get(pin_wait, tree_walk);
            start = end;
        }
        Ok(())
    }

    /// Point lookup in volume `vol_ord`'s L2P tree. Lock-free: pin the
    /// epoch barrier (one atomic load + one atomic store), clone the
    /// shard's published `ReadView`, walk it without touching the apply
    /// path. Flush no longer blocks reads — it physically frees pages
    /// only via the deferred-reclaim queue, which respects every
    /// active pin (see [`crate::epoch`]).
    pub fn get(&self, vol_ord: VolumeOrdinal, lba: Lba) -> Result<Option<L2pValue>> {
        let pin_started = std::time::Instant::now();
        let _pin = self.page_store.epoch().pin();
        let pin_wait = pin_started.elapsed();
        let volume = self.volume(vol_ord)?;
        let sid = shard_for_key_l2p(&volume.shards, lba);
        let shard = &volume.shards[sid];
        if shard.use_buffer {
            // read path uses the LIVE open_bfg (no pinned commit
            // guard here) so we walk the newest 3 ring slots.
            let open_bfg = self.bfg.open_bfg();
            match shard.l2p_buffer.lookup_for_open_bfg(open_bfg, lba) {
                crate::db::l2p_buffer::BufferLookup::Present(v) => {
                    self.metrics.record_l2p_buffer_lookup_hit();
                    self.metrics.record_l2p_get(pin_wait, Duration::ZERO);
                    return Ok(Some(v));
                }
                crate::db::l2p_buffer::BufferLookup::Tombstone => {
                    self.metrics.record_l2p_buffer_lookup_hit();
                    self.metrics.record_l2p_get(pin_wait, Duration::ZERO);
                    return Ok(None);
                }
                crate::db::l2p_buffer::BufferLookup::Absent => {
                    self.metrics.record_l2p_buffer_lookup_miss();
                }
            }
        }
        let (view, _active_read) = acquire_l2p_read_view(shard);
        let walk_started = std::time::Instant::now();
        let result = view.get(lba);
        let tree_walk = walk_started.elapsed();
        self.metrics.record_l2p_get(pin_wait, tree_walk);
        result
    }

    /// Batched L2P lookup inside volume `vol_ord`. Groups `lbas` by shard,
    /// loads each shard's published `ReadView` once, and walks every
    /// lba that falls to it. Output order matches input order;
    /// duplicates produce repeated results. Same epoch-pin model as
    /// [`get`](Self::get) — a single pin guards the whole batch.
    pub fn multi_get(&self, vol_ord: VolumeOrdinal, lbas: &[Lba]) -> Result<Vec<Option<L2pValue>>> {
        let mut out = Vec::new();
        self.multi_get_into(vol_ord, lbas, &mut out)?;
        Ok(out)
    }

    /// [`multi_get`](Self::multi_get) into `out`, which is cleared and then
    /// holds one entry per `lbas`: a caller that looks up on every host read
    /// can keep one `Vec` instead of allocating a result per call.
    pub fn multi_get_into(
        &self,
        vol_ord: VolumeOrdinal,
        lbas: &[Lba],
        out: &mut Vec<Option<L2pValue>>,
    ) -> Result<()> {
        out.clear();
        if lbas.is_empty() {
            return Ok(());
        }
        let pin_started = std::time::Instant::now();
        let _pin = self.page_store.epoch().pin();
        let pin_wait = pin_started.elapsed();
        self.metrics.record_l2p_multi_get_call(lbas.len());
        self.metrics.record_l2p_multi_get_pin(pin_wait);
        let volume_started = std::time::Instant::now();
        let volume = self.volume(vol_ord)?;
        self.metrics
            .record_l2p_multi_get_volume(volume_started.elapsed());
        out.resize(lbas.len(), None);
        let out = out.as_mut_slice();

        if lbas.len() <= MULTI_GET_STACK_INDICES {
            let mut order_buf = [0usize; MULTI_GET_STACK_INDICES];
            for (idx, slot) in order_buf.iter_mut().take(lbas.len()).enumerate() {
                *slot = idx;
            }
            let order = &mut order_buf[..lbas.len()];
            let sort_started = std::time::Instant::now();
            order.sort_unstable_by_key(|&idx| shard_for_key_l2p(&volume.shards, lbas[idx]));
            self.metrics
                .record_l2p_multi_get_sort(sort_started.elapsed());
            self.multi_get_ordered(&volume, lbas, order, out, pin_wait)?;
        } else {
            let mut order: Vec<usize> = (0..lbas.len()).collect();
            let sort_started = std::time::Instant::now();
            order.sort_unstable_by_key(|&idx| shard_for_key_l2p(&volume.shards, lbas[idx]));
            self.metrics
                .record_l2p_multi_get_sort(sort_started.elapsed());
            self.multi_get_ordered(&volume, lbas, &order, out, pin_wait)?;
        }
        Ok(())
    }

    /// Insert `lba → value` in volume `vol_ord`, returning the previous
    /// value if any. Auto-commits as a one-op transaction.
    pub fn insert(
        &self,
        vol_ord: VolumeOrdinal,
        lba: Lba,
        value: L2pValue,
    ) -> Result<Option<L2pValue>> {
        let mut tx = self.begin();
        tx.insert(vol_ord, lba, value);
        let (_, outcomes) = tx.commit_with_outcomes()?;
        match outcomes.into_iter().next().unwrap() {
            ApplyOutcome::L2pPrev(prev) => Ok(prev),
            _ => unreachable!("insert produces L2pPrev"),
        }
    }

    /// Delete `lba` from volume `vol_ord`, returning the previous value
    /// if any. Auto-commits as a one-op transaction.
    pub fn delete(&self, vol_ord: VolumeOrdinal, lba: Lba) -> Result<Option<L2pValue>> {
        let mut tx = self.begin();
        tx.delete(vol_ord, lba);
        let (_, outcomes) = tx.commit_with_outcomes()?;
        match outcomes.into_iter().next().unwrap() {
            ApplyOutcome::L2pDelete { prev, .. } => Ok(prev),
            _ => unreachable!("delete produces L2pDelete"),
        }
    }

    /// Range scan within volume `vol_ord`. Returns globally-key-ordered
    /// `(lba, value)` pairs by locking every shard of the volume and
    /// merging their individual range scans.
    pub fn range<R: RangeBounds<Lba>>(
        &self,
        vol_ord: VolumeOrdinal,
        range: R,
    ) -> Result<DbRangeIter> {
        let range = OwnedRange::new(range);
        let _pin = self.page_store.epoch().pin();
        let volume = self.volume(vol_ord)?;
        let mut items = Vec::new();
        for sid in l2p_shards_for_range(&volume.shards, &range) {
            let shard = &volume.shards[sid];
            let (view, _active_read) = acquire_l2p_read_view(shard);
            items.extend(view.range(range.clone())?.collect::<Result<Vec<_>>>()?);
        }
        items.sort_unstable_by_key(|(k, _)| *k);
        Ok(DbRangeIter::new(items))
    }

    /// [`range`](Self::range) as `get` sees it: the L2P buffer laid over the
    /// read view, so committed-but-unfolded mappings and deletions count.
    /// `range` itself walks the folded read view only — clone promotion's
    /// chunk collection is built on that and keeps it.
    ///
    /// onyx's discard / volume delete collects the blocks to clean up with
    /// this: on the folded view a mapping overwritten since the last fold
    /// still shows its OLD block — already retired by the overwrite and
    /// possibly reclaimed and reused — and the new block is missing.
    pub fn range_current<R: RangeBounds<Lba>>(
        &self,
        vol_ord: VolumeOrdinal,
        range: R,
    ) -> Result<DbRangeIter> {
        let volume = self.volume(vol_ord)?;
        let items = self.collect_range_current(&volume, &OwnedRange::new(range), false)?;
        Ok(DbRangeIter::new(items))
    }

    /// The sorted pairs behind [`range_current`](Self::range_current). `warm`
    /// loads the pages of each shard in batches first, for a range that is
    /// probably not cached.
    fn collect_range_current(
        &self,
        volume: &Volume,
        range: &OwnedRange,
        warm: bool,
    ) -> Result<Vec<(Lba, L2pValue)>> {
        let _pin = self.page_store.epoch().pin();
        let mut items = Vec::new();
        for sid in l2p_shards_for_range(&volume.shards, range) {
            let shard = &volume.shards[sid];
            let overlay = self.l2p_buffer_overlay(volume, sid, range);
            let (view, _active_read) = acquire_l2p_read_view(shard);
            if warm {
                view.warm_range(range)?;
            }
            view.for_each_range(range.clone(), |lba, value| {
                if !overlay.contains_key(&lba) {
                    items.push((lba, value));
                }
                Ok(())
            })?;
            items.extend(
                overlay
                    .into_iter()
                    .filter_map(|(lba, value)| value.map(|value| (lba, value))),
            );
        }
        items.sort_unstable_by_key(|(k, _)| *k);
        Ok(items)
    }

    /// Streaming variant of [`range`](Self::range). Currently an alias —
    /// the body delegates to `range`'s eager materialisation so every
    /// caller already gets a stable iterator surface, and a future commit
    /// can swap the body for a lazy frame-stack walker without touching
    /// call sites.
    pub fn range_stream<R: RangeBounds<Lba>>(
        &self,
        vol_ord: VolumeOrdinal,
        range: R,
    ) -> Result<DbRangeIter> {
        self.range(vol_ord, range)
    }

    /// Unordered, streaming scan over L2P mappings in `range`.
    ///
    /// This is intentionally not a replacement for [`range`](Self::range):
    /// callers that need globally sorted output should keep using `range`.
    /// Background maintenance paths such as GC only need to visit every live
    /// mapping once, so this avoids materialising and sorting millions of
    /// entries just to immediately iterate them.
    ///
    /// Sees what `get` sees: the L2P buffer is laid over the read view (onyx
    /// serves host reads of 32+ LBAs from here). Before 2026-10-09 it walked
    /// the folded view only, so until a BFG folded (up to the 30 s roll timer)
    /// a range read returned the previous mapping of an overwritten LBA, still
    /// returned a deleted one, and missed a first write entirely.
    pub fn scan_range_unordered<R, F>(
        &self,
        vol_ord: VolumeOrdinal,
        range: R,
        mut f: F,
    ) -> Result<()>
    where
        R: RangeBounds<Lba>,
        F: FnMut(Lba, L2pValue) -> Result<()>,
    {
        let range = OwnedRange::new(range);
        let volume = self.volume(vol_ord)?;
        for sid in l2p_shards_for_range(&volume.shards, &range) {
            let shard = &volume.shards[sid];
            let _pin = self.page_store.epoch().pin();
            let overlay = self.l2p_buffer_overlay(&volume, sid, &range);
            let (view, _active_read) = acquire_l2p_read_view(shard);
            if overlay.is_empty() {
                view.for_each_range(range.clone(), |lba, value| f(lba, value))?;
                continue;
            }
            view.for_each_range(range.clone(), |lba, value| {
                if overlay.contains_key(&lba) {
                    Ok(())
                } else {
                    f(lba, value)
                }
            })?;
            for (lba, value) in overlay {
                if let Some(value) = value {
                    f(lba, value)?;
                }
            }
        }
        Ok(())
    }

    /// Chunked variant of [`scan_range_unordered`](Self::scan_range_unordered)
    /// for background maintenance that may scan an entire volume. Each
    /// `(chunk, shard)` walk gets its own short epoch pin, so deferred page
    /// reclaim is not held hostage by a multi-second full-tree scan.
    ///
    /// This is best-effort maintenance visibility, not a transactionally
    /// consistent volume snapshot: concurrent writes may be observed in later
    /// chunks. Callers such as GC tolerate that and revalidate before rewrite.
    pub fn scan_range_unordered_chunked<F>(
        &self,
        vol_ord: VolumeOrdinal,
        start: Lba,
        end: Lba,
        chunk_lbas: u64,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(Lba, L2pValue) -> Result<()>,
    {
        if start >= end {
            return Ok(());
        }
        let chunk_lbas = chunk_lbas.max(1);
        let volume = self.volume(vol_ord)?;
        let mut chunk_start = start;
        while chunk_start < end {
            let chunk_end = chunk_start.saturating_add(chunk_lbas).min(end);
            let chunk_range = OwnedRange::new(chunk_start..chunk_end);
            for sid in l2p_shards_for_range(&volume.shards, &chunk_range) {
                let shard = &volume.shards[sid];
                let _pin = self.page_store.epoch().pin();
                let (view, _active_read) = acquire_l2p_read_view(shard);
                view.for_each_range(chunk_start..chunk_end, |lba, value| f(lba, value))?;
            }
            chunk_start = chunk_end;
        }
        Ok(())
    }

    /// Visit every live l2p_buffer entry (committed but possibly not yet
    /// folded into the published read view) for `vol_ord`.
    ///
    /// Pairs with [`Self::scan_range_unordered_chunked`], which sees only
    /// the folded read view: a remap that has committed into the
    /// open/quiescing/syncing buffer slot but whose BFG hasn't folded yet
    /// is **invisible** to the read-view scan. A reclaim that decides "no
    /// live mapping references PBA P" on the read-view scan alone can
    /// therefore free a PBA a committed-but-unfolded remap still points
    /// at. Callers that authorize frees (onyx `referenced_extents`) must
    /// OR this buffer view into the read-view scan. Over-counting a
    /// superseded buffer entry only delays reclaim one cycle (until the
    /// fold updates the read view); it never frees a live PBA.
    pub fn scan_l2p_buffer_values<F>(&self, vol_ord: VolumeOrdinal, mut f: F) -> Result<()>
    where
        F: FnMut(Lba, L2pValue),
    {
        let volume = self.volume(vol_ord)?;
        for shard in volume.shards.iter() {
            shard.l2p_buffer.for_each_live(|lba, value| f(lba, value));
        }
        Ok(())
    }

    /// **Fold-consistent** live-L2P scan for reclaim reference checks (onyx
    /// `referenced_extents`): per shard, hold `tree.read()` across BOTH the
    /// folded read-view scan AND the `l2p_buffer` scan, so a concurrent BFG
    /// fold cannot interleave between the two structures and make a migrating
    /// entry transiently invisible.
    ///
    /// **This is load-bearing for premature-free safety** (proven by soak:
    /// removing the lock and relying on scan-ORDER + publish-before-clear alone
    /// REINTRODUCED the read CRC under real fio load — 2026-06-09). The
    /// publish-before-clear invariant closes the buffer→tree *migration* window,
    /// but NOT a re-reference that COMMITS INTO THE BUFFER after the buffer pass
    /// and has not folded by the read-view pass (a concurrent dedup promote /
    /// remap onto the candidate PBA) → both-absent → premature free → CRC.
    /// Holding `tree.read()` blocks the fold so the read-view + buffer are a
    /// single consistent instant.
    ///
    /// `drain_one_syncing_shard` folds+publishes the syncing slot into the tree
    /// under `tree.write()`, then clears the slot AFTER dropping it. Buffer-mode
    /// commits do NOT take `tree.write` (they use `read_view.read` + the slot
    /// mutex), so this contends ONLY with the background flush/fold — but that
    /// IS on the commit-drain path, so a full-volume `tree.read()` here stalls
    /// the fold/checkpoint `tree.write()` and spikes commit latency. ⚠ The
    /// commit-spike cost is real but the lock is required for correctness; a fix
    /// must preserve this consistency (e.g. chunk the lock, or a cheaper
    /// reverify), NOT just drop it. `f` returning `Err` aborts the scan early
    /// (all-candidates-marked sentinel). See fixb_soak_exposed_referenced_extents_race.
    pub fn scan_l2p_live_consistent<F>(&self, vol_ord: VolumeOrdinal, mut f: F) -> Result<()>
    where
        F: FnMut(Lba, L2pValue) -> Result<()>,
    {
        let volume = self.volume(vol_ord)?;
        for shard in volume.shards.iter() {
            let _tree_guard = shard.tree.read();
            let _pin = self.page_store.epoch().pin();
            let (view, _active_read) = acquire_l2p_read_view(shard);
            view.for_each_range(.., |lba, value| f(lba, value))?;
            if shard.use_buffer {
                let mut err: Option<MetaDbError> = None;
                shard.l2p_buffer.for_each_live(|lba, value| {
                    if err.is_some() {
                        return;
                    }
                    if let Err(e) = f(lba, value) {
                        err = Some(e);
                    }
                });
                if let Some(e) = err {
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    /// Every unit the database still maps, whether a volume reaches it or only a
    /// snapshot does, for the walk that decides a restart: onyx rebuilds its
    /// allocator from it, so a unit left out is a block handed out twice.
    ///
    /// A leaf names each of its units once, with the value of one of the LBAs
    /// that map to it: with 8 LBAs to a unit the rest is most of the work.
    /// `f` is called from up to `threads` threads, in no order, and may see
    /// values that are stale by the time it runs (a buffered overwrite and the
    /// folded mapping it replaces are both reported): a superset, never less.
    /// Each shard is read under `tree.read()`, held across the tree walk and
    /// the buffer walk, so a mapping cannot slip between the two.
    ///
    /// A page shared by several roots (clones, snapshots) is read once, so a
    /// snapshot costs only what the volumes have overwritten since. Of one that is
    /// being dropped, what it has given up already does not count: nothing would
    /// ever give that back. One
    /// leaf-parent page (up to 256 leaves, 32 Ki LBAs) is one work item and one
    /// batched read: the serial scan took 75 s for 77 M mappings on nvme-box,
    /// which is hours for a 40 TiB volume.
    ///
    /// ⚠ Checkpoints wait for a shard as long as this walks it, and commits wait for
    /// them when a snapshot is taken. While there is load:
    /// [`scan_l2p_reachable_now`](Self::scan_l2p_reachable_now).
    pub fn scan_l2p_reachable_parallel<F>(&self, threads: usize, f: F) -> Result<()>
    where
        F: Fn(L2pValue) -> Result<()> + Sync,
    {
        self.scan_l2p_reachable(threads, |_, _, value| f(value), true)
    }

    /// The same without keeping anybody waiting: the units that are mapped when this
    /// is called and stay mapped at the same LBA, or in a snapshot, until it returns.
    /// Of what is mapped later, or moves to another LBA meanwhile, only some.
    ///
    /// `f` is also told where it is mapped, in one place of maybe many. It takes minutes, so
    /// whoever needs to know whether it still is asks [`get_in`](Self::get_in) again.
    ///
    /// A walk of a volume of 13 TiB takes up to 40 s for each shard on nvme-box. With
    /// the shard's lock held all writes stopped for 35 s when a snapshot came.
    pub fn scan_l2p_reachable_now<F>(&self, threads: usize, f: F) -> Result<()>
    where
        F: Fn(Tree, Lba, L2pValue) -> Result<()> + Sync,
    {
        self.scan_l2p_reachable(threads, f, false)
    }

    /// Every mapping of these LBAs in the tree, as [`multi_get`](Self::multi_get) has them.
    /// `None` if there is no such tree any more, or if it is being dropped.
    pub fn get_in(&self, tree: Tree, lbas: &[Lba]) -> Result<Option<Vec<Option<L2pValue>>>> {
        match tree {
            Tree::Head(volume) => match self.multi_get(volume, lbas) {
                Err(_) if !self.volumes.read().contains_key(&volume) => Ok(None),
                found => found.map(Some),
            },
            Tree::Snapshot(snapshot) => {
                let view = self.snapshot_view(snapshot);
                view.map(|view| lbas.iter().map(|lba| view.get(*lba)).collect()).transpose()
            }
        }
    }

    fn scan_l2p_reachable<F>(&self, threads: usize, f: F, holds_shards: bool) -> Result<()>
    where
        F: Fn(Tree, Lba, L2pValue) -> Result<()> + Sync,
    {
        // The guard keeps snapshots from being dropped, the pin keeps freed page
        // ids from returning.
        let _views = self.snapshot_views.read();
        let _pin = self.page_store.epoch().pin();
        #[cfg(test)]
        test_scan_step();
        let seen = SeenPages::new(self.page_store.high_water());
        let walk = |tree: Tree, view: &crate::paged::ReadView, from: Lba| {
            let parents = view.leaf_parents(from)?;
            crate::par::for_each_index(threads, parents.len(), |i| {
                view.visit_leaf_parent(&parents[i], |pid| seen.insert(pid), |leaf, start, below| {
                    let found = |lba, value| f(tree, view.lba_of(start + lba), value);
                    if below == 0 {
                        return leaf_for_each_unit(leaf, found);
                    }
                    leaf_for_each_at(leaf, |lba, value| if lba < below { Ok(()) } else { found(lba, value) })
                })
            })
        };
        let volumes: Vec<_> = self.volumes.read().values().cloned().collect();
        let mut views = Vec::new();
        let shards = volumes.iter().flat_map(|volume| volume.shards.iter().map(|shard| (volume.ord, shard)));
        for (volume, shard) in shards {
            let tree = Tree::Head(volume);
            let _tree_guard = shard.tree.read();
            let (view, active_read) = acquire_l2p_read_view(shard);
            if holds_shards {
                walk(tree, &view, 0)?;
            } else {
                views.push((tree, view, active_read));
            }
            if shard.use_buffer {
                let mut result = Ok(());
                shard.l2p_buffer.for_each_live(|lba, value| {
                    if result.is_ok() {
                        result = f(tree, lba, value);
                    }
                });
                result?;
            }
        }
        #[cfg(test)]
        test_scan_step();
        // Only now: what a volume had when this began and has no more when its turn
        // comes may be in a snapshot that was taken in between.
        let snapshots = self.snapshots();
        while let Some((tree, view, _active_read)) = views.pop() {
            walk(tree, &view, 0)?;
        }
        for snapshot in &snapshots {
            for &root in snapshot.l2p_shard_roots.iter() {
                let view = crate::paged::ReadView::of_durable_root(root, &self.page_cache)?;
                walk(Tree::Snapshot(snapshot.id), &view, snapshot.released_below)?;
            }
        }
        Ok(())
    }

    // -------- range delete (SPEC §3.2) ----------------------------------

    /// Delete every mapping in `[start, end)` of one volume and return the LSN
    /// of the last record, or [`last_applied_lsn`](Self::last_applied_lsn) when
    /// nothing was mapped.
    ///
    /// Runs in chunks of at most [`CHUNK_LBAS`](chunked::CHUNK_LBAS) LBAs. Each chunk
    /// is one `Discard` record and one atomic step in line with the commits
    /// ([`laned_range_op`](Self::laned_range_op)). A range that fits one
    /// chunk is therefore atomic; a longer one is not: a crash or an error in
    /// the middle leaves the chunks before it deleted, and calling again with
    /// the same range finishes the job. A mapping committed to the range while
    /// the call runs may or may not survive it.
    ///
    /// Unmapped space costs index-page reads only, so `end` may be far past the
    /// last mapping.
    pub fn range_delete(&self, vol_ord: VolumeOrdinal, start: Lba, end: Lba) -> Result<Lsn> {
        self.range_delete_with(vol_ord, start, end, &mut |_| Ok(()))
    }

    /// [`range_delete`](Self::range_delete), handing `on_freed` the blocks
    /// nothing refers to any more. Without authoritative refcounts nobody can
    /// tell, and it gets none.
    pub fn range_delete_with(
        &self,
        vol_ord: VolumeOrdinal,
        start: Lba,
        end: Lba,
        on_freed: OnFreed,
    ) -> Result<Lsn> {
        let total_started = std::time::Instant::now();
        self.metrics.record_range_delete_call();
        let result = self.range_delete_chunks(vol_ord, start, end, on_freed);
        match &result {
            Ok(chunks) => {
                if chunks.count == 0 {
                    self.metrics.record_range_delete_noop();
                } else {
                    self.metrics.record_range_delete_chunks(chunks.count);
                }
                self.metrics
                    .record_range_delete_success(total_started.elapsed());
            }
            Err(_) => self
                .metrics
                .record_range_delete_error(total_started.elapsed()),
        }
        result.map(|chunks| chunks.last_lsn.unwrap_or_else(|| self.last_applied_lsn()))
    }

    /// The start of the first leaf at or after `from` that maps anything in
    /// `vol_ord`, or `from` itself if that lies in the middle of one.
    pub fn next_mapped_lba(&self, vol_ord: VolumeOrdinal, from: Lba) -> Result<Option<Lba>> {
        let volume = self.volume(vol_ord)?;
        let mut next: Option<Lba> = None;
        for (sid, shard) in volume.shards.iter().enumerate() {
            // Before the view, so an entry that folds meanwhile is in one of them.
            let buffered = self.l2p_buffer_overlay(&volume, sid, &OwnedRange::new(from..));
            let _pin = self.page_store.epoch().pin();
            let (view, _active_read) = acquire_l2p_read_view(shard);
            let leaf = view.next_leaf_base(from)?.map(|leaf| leaf.max(from));
            next = next.into_iter().chain(leaf).chain(buffered.into_keys()).min();
        }
        Ok(next)
    }

    fn range_delete_chunks(
        &self,
        vol_ord: VolumeOrdinal,
        start: Lba,
        end: Lba,
        on_freed: OnFreed,
    ) -> Result<ChunksDone> {
        if start >= end {
            return Ok(ChunksDone::default());
        }
        let volume = self.volume(vol_ord)?;
        // First writes that are still only in the L2P buffer have no leaf to be
        // found through. Taken before any read view, so an entry that folds
        // meanwhile is found through its leaf instead.
        let mut buffered: Vec<Lba> = Vec::new();
        for sid in 0..volume.shards.len() {
            let all = OwnedRange::new(start..end);
            buffered.extend(self.l2p_buffer_overlay(&volume, sid, &all).into_keys());
        }
        buffered.sort_unstable();
        let next_mapped = |from: Lba| {
            let mut next = buffered.get(buffered.partition_point(|&lba| lba < from)).copied();
            let _pin = self.page_store.epoch().pin();
            for shard in &volume.shards {
                let (view, _active_read) = acquire_l2p_read_view(shard);
                if let Some(leaf) = view.next_leaf_base(from)? {
                    next = Some(next.map_or(leaf, |lba| lba.min(leaf)));
                }
            }
            Ok(next)
        };
        self.for_each_chunk(start, end, next_mapped, |start, end| {
            // Ungated pass: reads the pages the gated one needs, and finds the
            // chunks that hold no mapping without stopping anyone.
            let range = OwnedRange::new(start..end);
            let mapped = self.collect_range_current(&volume, &range, true)?.len();
            if mapped == 0 {
                return Ok(None);
            }
            let mut freed = FreedMappings::new();
            let done = self.range_delete_chunk(vol_ord, start, end, mapped, &mut freed)?;
            on_freed(freed)?;
            self.gave_up(mapped)?;
            Ok(done)
        })
    }

    /// One atomic step of [`range_delete`](Self::range_delete). `mapped` is how
    /// many mappings there were a moment ago.
    fn range_delete_chunk(
        &self,
        vol_ord: VolumeOrdinal,
        start: Lba,
        end: Lba,
        mapped: usize,
        freed: &mut FreedMappings,
    ) -> Result<Option<StepDone>> {
        let mut times = StepTimes::default();
        let op = crate::lifecycle_log::LifecycleOp::Discard {
            vol_ord,
            start_lba: start,
            count: u32::try_from(end - start).expect("chunk is far below u32::MAX LBAs"),
        };
        let done = if self.l2p_buffer_enabled {
            self.laned_range_op(&mut times, vol_ord, start..end, op, || Ok(true), freed)?
        } else {
            self.lifecycle_step(
                &mut times,
                || {
                    let volume = self.volume(vol_ord)?;
                    let range = OwnedRange::new(start..end);
                    let captured = self.collect_range_current(&volume, &range, false)?;
                    Ok((!captured.is_empty()).then_some((op, captured)))
                },
                |lsn, bfg, captured| {
                    *freed = apply_l2p_range_delete(
                        &self.volumes.read(),
                        &self.refcount_shards,
                        lsn,
                        bfg,
                        vol_ord,
                        &captured,
                        &self.snap_info_for_vol(vol_ord),
                        self.rc_authoritative_reclaim,
                    )?;
                    Ok(())
                },
            )?
        };
        let metrics = &self.metrics;
        metrics.record_range_delete_drop_gate_wait(times.drop_gate_wait);
        metrics.record_range_delete_apply_gate_wait(times.apply_gate_wait);
        metrics.record_range_delete_scan(times.plan, mapped);
        if done.is_some() {
            metrics.record_range_delete_wal(times.journal);
            metrics.record_range_delete_apply_wait(times.turn_wait);
            metrics.record_range_delete_apply(times.apply);
        }
        Ok(done)
    }
}
