use super::*;
use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

const MULTI_GET_STACK_INDICES: usize = 64;
const RANGE_SHARD_ENUM_LEAF_CAP: u64 = 4096;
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

struct ActiveShardRead<'a> {
    shard: &'a L2pShard,
}

impl Drop for ActiveShardRead<'_> {
    fn drop(&mut self) {
        self.shard.active_readers.fetch_sub(1, Ordering::Release);
    }
}

fn acquire_l2p_read_view(shard: &L2pShard) -> (Arc<crate::paged::ReadView>, ActiveShardRead<'_>) {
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

fn l2p_shards_for_range(shards: &[L2pShard], range: &OwnedRange) -> Vec<usize> {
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

    let first_leaf = start >> crate::paged::format::LEAF_SHIFT;
    let last_leaf = (end_exclusive - 1) >> crate::paged::format::LEAF_SHIFT;
    let leaf_count = last_leaf - first_leaf + 1;
    if leaf_count > RANGE_SHARD_ENUM_LEAF_CAP {
        return (0..shards.len()).collect();
    }

    let mut seen = vec![false; shards.len()];
    let mut out = Vec::with_capacity(shards.len().min(leaf_count as usize));
    for leaf_idx in first_leaf..=last_leaf {
        let lba = leaf_idx << crate::paged::format::LEAF_SHIFT;
        let sid = shard_for_key_l2p(shards, lba);
        if !seen[sid] {
            seen[sid] = true;
            out.push(sid);
        }
    }
    out.sort_unstable();
    out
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
    fn l2p_buffer_overlay(
        &self,
        volume: &Volume,
        sid: usize,
        range: &OwnedRange,
    ) -> std::collections::HashMap<Lba, Option<L2pValue>> {
        let mut out = std::collections::HashMap::new();
        let shard = &volume.shards[sid];
        if !shard.use_buffer {
            return out;
        }
        let open_bfg = self.bfg.open_bfg();
        let start = range_start_inclusive(range);
        match range_end_exclusive(range) {
            Some(end) if end <= start => {}
            Some(end) if end - start <= OVERLAY_PROBE_MAX_LBAS => {
                // Whole leaves route to one shard: keep the leaves `sid` owns.
                let mut lbas = Vec::new();
                let mut lba = start;
                while lba < end {
                    let stop = (((lba >> crate::paged::format::LEAF_SHIFT) + 1)
                        << crate::paged::format::LEAF_SHIFT)
                        .min(end);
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
            ApplyOutcome::L2pPrev(prev) => Ok(prev),
            _ => unreachable!("delete produces L2pPrev"),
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
        let range = OwnedRange::new(range);
        let _pin = self.page_store.epoch().pin();
        let volume = self.volume(vol_ord)?;
        let mut items = Vec::new();
        for sid in l2p_shards_for_range(&volume.shards, &range) {
            let shard = &volume.shards[sid];
            let overlay = self.l2p_buffer_overlay(&volume, sid, &range);
            let (view, _active_read) = acquire_l2p_read_view(shard);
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
        Ok(DbRangeIter::new(items))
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

    // -------- range delete (SPEC §3.2) ----------------------------------

    /// Bulk L2P delete over `[start, end)` for one volume. The
    /// plan-apply path mirrors [`drop_snapshot`](Self::drop_snapshot):
    /// take `drop_gate.write()` + `apply_gate.write()`, scan the range
    /// to build the `(lba, head_pba(value))` `captured` list, submit a
    /// `LifecycleOp::Discard` (auto-split when the scan exceeds
    /// [`MAX_RANGE_DELETE_CAPTURED`]), and apply inline under the held
    /// apply gate. Each apply emits one decref per captured entry
    /// under SPEC §4.4 leaf-rc-suppress.
    ///
    /// Returns the LSN of the last submitted record. An empty range
    /// (`start >= end`) or a range with no live mappings returns
    /// [`last_applied_lsn`](Self::last_applied_lsn) without touching
    /// the WAL — replay has nothing to do, and callers get the current
    /// high-water LSN the same way [`commit`](Self::begin) does.
    ///
    /// Freed pba lists (for onyx's `SpaceAllocator` callback) are not
    /// exposed on this return; callers that need them can route a
    /// single-chunk range through a `Transaction::commit_with_outcomes`-
    /// style helper in a later session. page-rc removal keeps the entry-point
    /// signature minimal; freed_pba observability is S6 / page-rc removal follow-up.
    pub fn range_delete(&self, vol_ord: VolumeOrdinal, start: Lba, end: Lba) -> Result<Lsn> {
        let total_started = std::time::Instant::now();
        self.metrics.record_range_delete_call();
        if start >= end {
            self.metrics.record_range_delete_noop();
            self.metrics
                .record_range_delete_success(total_started.elapsed());
            return Ok(self.last_applied_lsn());
        }

        let drop_gate_started = std::time::Instant::now();
        let _drop_guard = self.drop_gate.write();
        self.metrics
            .record_range_delete_drop_gate_wait(drop_gate_started.elapsed());

        // No forced BFG sync at entry. This path used to run
        // `flush_with_gate(Forced)` here to drain in-flight flush IO so
        // `apply_l2p_range_delete`'s rc mutation could not be clobbered by a
        // concurrent flush IO phase. PBA refcount apply stages decrefs into
        // the OPEN group while flush writes the FROZEN syncing group, so there
        // is nothing left to clobber. Per-L2P-page refcounting is gone.
        //
        // The removed force-sync was the root of the "range_delete stalls
        // the whole commit pipeline" stall: it held `drop_gate.write`
        // across a FULL forced BFG sync, parking every `commit_ops` writer
        // at `drop_gate.read` for that entire duration (multi-second at
        // high pipeline depth / large dirty set — the "22-94s stall /
        // buffer head stuck" class). The `force_compact_l2p_buffers()`
        // below now does the only drain range_delete actually needs (so the
        // scan sees buffer-only entries); decref durability rides the
        // Discard lifecycle journal record (gen-stamped idempotent on
        // replay) and is captured by the next natural background sync.
        //
        // gate-shrink: `_bfg_guard.record_lsn(lsn)` (per chunk
        // below) records this op's WAL LSNs into `slot_max_lsn(open_bfg)`
        // so `run_sync_cycle_body`'s `wal_checkpoint` watermark reflects
        // them and the WAL segment is eventually pruned. `closing_open`
        // makes `enter()` wait out (not race) a concurrent background roll,
        // so entering the current Open BFG without rolling it ourselves is
        // safe. Range delete submits one WAL record per chunk; the guard is
        // entered once and `record_lsn` is called per chunk inside the
        // submit loop.
        let _bfg_guard = self.bfg.enter();

        let apply_gate_started = std::time::Instant::now();
        let _apply_guard = self.apply_gate.write();
        self.metrics
            .record_range_delete_apply_gate_wait(apply_gate_started.elapsed());

        // Drain THIS volume's L2P buffer into its tree so the per-shard
        // `tree.range` scan below sees buffer-only entries. With the entry
        // force-sync removed (buffer-backed journal above), this drain is LOAD-BEARING
        // (it was a defensive no-op while the forced sync drained first).
        // Scoped to `vol_ord` — range_delete reads/mutates only this
        // volume, so folding every volume's buffer here (the old full
        // `force_compact_l2p_buffers`) would inflate the `drop_gate.write`
        // hold by the OTHER volumes' buffers and stall their writers for
        // no reason. `drop_gate.write` keeps the slots from refilling;
        // no-op when the buffer is disabled.
        if let Err(err) = self.force_compact_l2p_buffers_for_volume(vol_ord) {
            self.metrics
                .record_range_delete_error(total_started.elapsed());
            return Err(err);
        }

        let volume = match self.volume(vol_ord) {
            Ok(volume) => volume,
            Err(err) => {
                self.metrics
                    .record_range_delete_error(total_started.elapsed());
                return Err(err);
            }
        };
        // Clone volume map up front — apply_op_bare needs it, and we
        // want to avoid holding `volumes.read()` across the WAL
        // submit + cvar wait pair (mirrors `commit_ops`).
        let volumes_map = self.volumes.read().clone();

        // scan each shard under its own mutex, collect
        // (lba, full_value) for every live mapping in the range. Full
        // value is needed so the apply-time snap-pin check can match
        // audit semantics (distinct (V, lba, value_28B) tuples). Locks
        // are released before WAL submit so the submit path can rotate
        // segments / fsync without the shard mutex held.
        let scan_started = std::time::Instant::now();
        let captured_result = scan_l2p_range(&volume, start, end);
        let captured_len = captured_result.as_ref().map_or(0, Vec::len);
        self.metrics
            .record_range_delete_scan(scan_started.elapsed(), captured_len);
        let captured = match captured_result {
            Ok(captured) => captured,
            Err(err) => {
                self.metrics
                    .record_range_delete_error(total_started.elapsed());
                return Err(err);
            }
        };

        if captured.is_empty() {
            self.metrics.record_range_delete_noop();
            self.metrics
                .record_range_delete_success(total_started.elapsed());
            return Ok(self.last_applied_lsn());
        }

        let result = self.range_delete_via_lifecycle(
            &volumes_map,
            vol_ord,
            start,
            end,
            &captured,
            &_bfg_guard,
            total_started,
        );
        if result.is_ok() {
            self.metrics
                .record_range_delete_success(total_started.elapsed());
        }
        result
    }

    /// Buffer-mode `range_delete` body: emit
    /// [`crate::lifecycle_log::LifecycleOp::Discard`] records covering
    /// `[start, end)`. Each record pairs `reserve_unlogged` (one LSN
    /// for the apply slot) with `journal.append` (per-record fsync),
    /// then drives the captured subrange through
    /// [`apply_l2p_range_delete`]. One LSN per record keeps the
    /// `next_lsn` / `last_applied_lsn` contract intact (every reserved
    /// LSN is matched by exactly one `finish_global_apply`) —
    /// mirroring the WAL path's per-chunk pattern but with the
    /// lifecycle journal as the durability target.
    ///
    /// Range chunking: Discard's `count: u32` caps a single record at
    /// `u32::MAX` LBAs (≈ 17 TiB at 4 KiB), so a range above that
    /// emits multiple records. Typical TRIM never trips the limit;
    /// the loop iterates once in steady state.
    ///
    /// Crash semantics: every `journal.append` is a per-record fsync,
    /// so the Discard intent is durable before apply runs. A crash
    /// between records, or mid-apply within a record, is recovered
    /// by `Db::open` rescanning the L2P over `[start_lba, start_lba +
    /// count)` per Discard record (whatever the live apply has
    /// already deleted is gone from the rescan) and re-applying via
    /// [`apply_l2p_range_delete`]; page-generation guards keep
    /// already-stamped pages skip-safe.
    #[allow(clippy::too_many_arguments)]
    fn range_delete_via_lifecycle(
        &self,
        volumes_map: &HashMap<VolumeOrdinal, Arc<Volume>>,
        vol_ord: VolumeOrdinal,
        start: Lba,
        end: Lba,
        captured: &[(Lba, L2pValue)],
        bfg_guard: &crate::bfg::BfgGuard<'_>,
        total_started: std::time::Instant,
    ) -> Result<Lsn> {
        let journal = self.lifecycle_journal.as_ref().ok_or_else(|| {
            MetaDbError::Corruption("range_delete: buffer mode without lifecycle journal".into())
        })?;

        // How many u32::MAX-sized LBA chunks does the range need?
        // Almost always 1; bigger values are recorded so dashboards
        // see the real shape if a caller TRIMs > 17 TiB.
        let total_range = end - start;
        let chunk_count = ((total_range + u32::MAX as u64 - 1) / u32::MAX as u64).max(1) as usize;
        self.metrics.record_range_delete_chunks(chunk_count);

        let mut last_lsn = self.last_applied_lsn();
        let mut cursor = start;
        let mut captured_cursor = 0usize;
        while cursor < end {
            let chunk_end = if end - cursor > u32::MAX as u64 {
                cursor + u32::MAX as u64
            } else {
                end
            };
            let count = (chunk_end - cursor) as u32;

            // Pick the slice of `captured` that falls inside this
            // chunk's LBA range. captured is sorted by lba, so we
            // can walk forward.
            let chunk_start_idx = captured_cursor;
            while captured_cursor < captured.len() && captured[captured_cursor].0 < chunk_end {
                captured_cursor += 1;
            }
            let chunk_captured = &captured[chunk_start_idx..captured_cursor];

            // Reserve one LSN that doubles as the apply slot and the
            // discard intent's "logical" position. `journal.append`
            // is the actual durability fsync; `reserve_unlogged`
            // only bumps the WAL counter so commit_cvar / dispatch
            // ordering stays in lockstep with the live apply
            // sequence.
            let wal_started = std::time::Instant::now();
            let lifecycle_op = crate::lifecycle_log::LifecycleOp::Discard {
                vol_ord,
                start_lba: cursor,
                count,
            };
            let body = crate::lifecycle_log::op::encode(&lifecycle_op);
            let submit_result = self.lsn_alloc.reserve(|_| {}).and_then(|reserved_lsn| {
                journal.lock().append(&body).map(|seq| {
                    self.set_lifecycle_applied_watermark(seq);
                    reserved_lsn
                })
            });
            let lsn = match submit_result {
                Ok(lsn) => {
                    self.metrics.record_range_delete_wal(wal_started.elapsed());
                    lsn
                }
                Err(err) => {
                    self.metrics.record_range_delete_wal(wal_started.elapsed());
                    self.metrics
                        .record_range_delete_error(total_started.elapsed());
                    self.poison_commit_waiters(&err);
                    return Err(err);
                }
            };
            bfg_guard.record_lsn(lsn);
            if let Err(err) = self.faults.inject(FaultPoint::CommitPostWalBeforeApply) {
                self.metrics
                    .record_range_delete_error(total_started.elapsed());
                self.poison_commit_waiters(&err);
                return Err(err);
            }

            // Under apply_gate.write no one else can apply, so the
            // cvar wait is defensive and usually passes immediately.
            let wait_started = std::time::Instant::now();
            self.wait_for_global_apply_turn(lsn)?;
            self.metrics
                .record_range_delete_apply_wait(wait_started.elapsed());

            let snap_lookup = |vol: VolumeOrdinal| -> Vec<SnapInfo> { self.snap_info_for_vol(vol) };
            let apply_started = std::time::Instant::now();
            let apply_result = apply_l2p_range_delete(
                volumes_map,
                &self.refcount_shards,
                lsn,
                bfg_guard.bfg(),
                vol_ord,
                chunk_captured,
                &snap_lookup(vol_ord),
                self.rc_authoritative_reclaim,
            );
            match apply_result {
                Ok(_outcome) => self
                    .metrics
                    .record_range_delete_apply(apply_started.elapsed()),
                Err(err) => {
                    self.metrics
                        .record_range_delete_apply(apply_started.elapsed());
                    self.metrics
                        .record_range_delete_error(total_started.elapsed());
                    self.poison_commit_waiters(&err);
                    return Err(err);
                }
            }
            if let Err(err) = self.faults.inject(FaultPoint::CommitPostApplyBeforeLsnBump) {
                self.metrics
                    .record_range_delete_error(total_started.elapsed());
                self.poison_commit_waiters(&err);
                return Err(err);
            }

            self.finish_global_apply(lsn)?;
            self.advance_dispatch_lsn(lsn);
            last_lsn = lsn;
            cursor = chunk_end;
        }
        Ok(last_lsn)
    }
}
