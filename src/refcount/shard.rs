//! Refcount shard: a [`PagedRefcountArray`] fronted by a BFG_SIZE-slot BFG
//! ring of [`DeltaMap`]s.
//!
//! ## Why a BFG-slot ring (mirrors L2P)
//!
//! Under `rc_authoritative_reclaim` the refcount is *derived* from L2P
//! remaps (`incref(new) + decref(old)`). L2P buffers its updates in a
//! BFG_SIZE-slot BFG ring ([`crate::db::l2p_buffer::L2pBuffer`]) and the sync
//! folds only the frozen Syncing slot, so L2P durability is keyed to a
//! clean per-BFG `checkpoint_lsn` prefix. refcount must fold on the SAME
//! boundary: metadb has no data-plane WAL, so on crash onyx re-derives
//! the data plane by replaying its LV2 buffer and re-issuing the L2P
//! remaps; rc net-zero idempotency on replay holds ONLY when rc-durable
//! reflects exactly the same commit set as L2P-durable. A free-running rc
//! fold (the old drainer) could make rc durable ahead of L2P for
//! open-BFG commits → replay double-count. Keying rc deltas by BFG and
//! folding only the Syncing slot closes that, and bounds each fold to one
//! BFG (killing the unbounded force-drain commit spike).
//!
//! ## Read path (`get` / `lookup_entry`)
//!
//! refcount is *cumulative*, so the effective rc = on-disk array base +
//! the SUM of pending deltas across all of the ring's slots (unlike L2P's
//! newest-slot-wins). Underflow is floored to 0 via
//! [`super::merge_read_or_floor`] (the same transient-checkpoint-race
//! floor as before).
//!
//! ## Apply path (`stage`)
//!
//! `stage(bfg, …)` merges its delta into `delta_slots[bfg & (BFG_SIZE - 1)]`
//! after reading the cumulative prev. Like `stage_batch`, it samples the array
//! before taking `fold_lock.read()`, validates `fold_epoch`, then locks all
//! of the ring's slots in order. This makes the base + pending view atomic
//! with respect to a checkpoint's publish-before-clear move, which is
//! required for an exact `prev > 0 && new == 0` freed transition.
//!
//! ## Fold path (`begin_checkpoint`)
//!
//! `begin_checkpoint(bfg)` folds ONLY `delta_slots[bfg & (BFG_SIZE - 1)]` (the
//! frozen Syncing slot — `promote_to_syncing` required `inflight == 0`, so it
//! receives no concurrent inserts). It is **publish-before-clear**: it
//! folds the slot's entries into the array (via `stage_deltas_in_memory`,
//! which installs into the page cache + page table) and only THEN clears
//! the slot. So a concurrent cumulative read can transiently *over*-count
//! (slot still full + array already folded) but never *under*-count — the
//! safe direction (no spurious `freed_pba`).
//!
//! Because the Syncing slot holds exactly BFG `bfg`'s rc deltas, and every
//! commit with `lsn <= wal_checkpoint(bfg)` is stamped to `bfg` or an
//! earlier (already-folded) BFG, folding the slot makes rc durable to
//! `wal_checkpoint` — the SAME boundary L2P's `drain_syncing_slot_into_trees`
//! reaches. So the flush's existing per-shard `durable_seq =
//! wal_checkpoint.max(prev)` (selected) / `prev` (unselected) is already
//! correct for rc, exactly as for a non-buffered L2P shard; no separate
//! watermark term is needed (the slot-keying — not a cap — is what keeps rc
//! durability aligned with L2P's `checkpoint_lsn` prefix).
//!
//! `begin_checkpoint_all_slots` folds every slot — used by the threads-OFF
//! inline flush and by recovery (rc analogue of `L2pBuffer::drain_all_slots`).
//!
//! ## Lock order
//!
//! Commit staging takes `fold_lock.read()` then all `delta_slots` in ascending
//! order; after every slot guard is acquired it releases the fold guard before
//! merging. Checkpoint publish takes `fold_lock.write()` before touching its
//! slot. Read-only cumulative lookups take at most one slot at a time.
//!
//! ## v27 segment overlay
//!
//! The durable delta-run persist path (`begin_checkpoint_streaming_persist`)
//! appends a compact segment to disk INSTEAD of folding the base array, then
//! publishes the drained deltas into `segment_overlay` (a merged `DeltaMap` of
//! every un-condensed segment) under `fold_lock.write()` before clearing the
//! slot. Reads add the overlay term between the pending slots and the base
//! (probe order slots → overlay → base, so a publish-before-clear tear
//! over-counts, never under-counts). Mutations sample the overlay INSIDE their
//! fold-read window so a concurrent append cannot double-count it against the
//! held slots. The overlay is mutated ONLY under `fold_lock.write()` (append
//! merges, condense clears) and is guarded on the hot path by the lock-free
//! `segment_overlay_len` atomic — zero when persist is off, so an off run takes
//! no new locks and is byte/behaviour-identical to the eager base-page fold.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::RcEntry;
use super::array::{
    ENTRIES_PER_PAGE, PagedRefcountArray, STAGE_BASE_READ_BATCH_PAGES, StagedDeltas, StagedPageMeta,
};
use super::delta::{DeltaMap, Pending};
use super::segment_dir::SegmentDescriptor;
use crate::cache::PageCache;
use crate::error::{MetaDbError, Result};
use crate::page_store::PageStore;
use crate::types::{Bfg, Lsn, NULL_PAGE, PageId, Pba};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RefcountApplyStageTimings {
    pub base_page_lookup: Duration,
    pub fold_lock_wait: Duration,
    pub slot_lock_wait: Duration,
    pub pending_slot_scan: Duration,
    pub delta_merge: Duration,
    pub base_lookup_attempts: u64,
    pub epoch_retries: u64,
    pub sampled_pbas: u64,
}

#[inline]
fn sample_refcount_breakdown(lsn: Lsn) -> bool {
    // Mix the commit LSN before sampling so BFG and checkpoint periods do not
    // alias with the sample selector. Every bucket in one commit still makes
    // the same decision, preserving the commit's complete PBA shape.
    let mut mixed = lsn.wrapping_add(0x9e37_79b9_7f4a_7c15);
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (mixed ^ (mixed >> 31)) & 0x0f == 0
}

#[inline]
fn active_slot_mask(slots: &[parking_lot::MutexGuard<'_, DeltaMap>], open_idx: usize) -> u16 {
    debug_assert_eq!(slots.len(), BFG_SLOTS);
    debug_assert!(open_idx < slots.len());
    slots
        .iter()
        .enumerate()
        .fold(1u16 << open_idx, |mask, (idx, slot)| {
            if slot.is_empty() {
                mask
            } else {
                mask | (1u16 << idx)
            }
        })
}

#[inline]
fn scan_active_locked_pending(
    slots: &[parking_lot::MutexGuard<'_, DeltaMap>],
    mut active_slots: u16,
    pba: Pba,
) -> (i64, Lsn, bool) {
    let mut net = 0i64;
    let mut max_lsn = 0u64;
    let mut any = false;
    while active_slots != 0 {
        let slot_idx = active_slots.trailing_zeros() as usize;
        active_slots &= active_slots - 1;
        let slot = &slots[slot_idx];
        if let Some(pending) = slot.get(pba) {
            net += pending.delta;
            max_lsn = max_lsn.max(pending.last_lsn);
            any = true;
        }
    }
    (net, max_lsn, any)
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn merge_staged_action(
    open: &mut DeltaMap,
    pba: Pba,
    delta: i64,
    lsn: Lsn,
    replay_skip: bool,
    base: RcEntry,
    page_lsn: Lsn,
    net: i64,
    max_lsn: Lsn,
    any: bool,
    overlay: (i64, Lsn, bool),
    context: &'static str,
    zero_decref_is_noop: bool,
) -> Result<(u32, u32)> {
    // v27: fold the un-condensed-segment overlay term into the pending sample.
    // The caller sampled `overlay` INSIDE its fold-read window (verdict b), so a
    // concurrent persist checkpoint's publish-before-clear cannot double-count
    // it against the still-held slot deltas.
    let (overlay_net, overlay_lsn, overlay_any) = overlay;
    let net = net + overlay_net;
    let max_lsn = max_lsn.max(overlay_lsn);
    let any = any || overlay_any;
    if replay_skip && !any && page_lsn >= lsn {
        return Ok((base.rc, base.rc));
    }
    // The caller holds a fold-epoch-validated base plus every slot guard, so
    // this is a coherent mutation sample. Unlike a plain get, an underflow here
    // is not a publish-before-clear tear and must not be hidden by a read floor.
    let merged_prev = super::apply_delta_pure(base, net, max_lsn)?;
    if zero_decref_is_noop && delta < 0 && merged_prev.rc == 0 {
        return Ok((0, 0));
    }
    let (post, skipped) = super::apply_delta_or_skip(merged_prev, delta, lsn)?;
    if skipped {
        super::note_decref_underflow_skip(delta, lsn, merged_prev.rc, context);
        return Ok((merged_prev.rc, merged_prev.rc));
    }
    open.merge(pba, delta, lsn);
    Ok((merged_prev.rc, post.rc))
}

/// Number of BFG ring slots. Single source of truth is the BFG state machine's
/// `BFG_SIZE`; mirroring it here as a `const` alias keeps the slot arrays and
/// masks in lockstep with a ring-depth change (must be a power of two).
const BFG_SLOTS: usize = crate::bfg::BFG_SIZE;
/// One bit per ring slot. `u16` (not `u8`) so `1 << BFG_SLOTS` does not overflow
/// at `BFG_SLOTS == 8` (a `u8` shift by 8 is UB/panic).
const ALL_SLOT_MASK: u16 = (1u16 << BFG_SLOTS) - 1;

#[inline]
fn slot_index(bfg: Bfg) -> usize {
    (bfg as usize) & (BFG_SLOTS - 1)
}

/// Every ring-slot index `[0, 1, .., BFG_SLOTS - 1]`. Used by the "fold every
/// slot" paths (threads-off inline flush, open-time condense). MUST track
/// `BFG_SLOTS` — a hard-coded `[0, 1, 2, 3]` silently drops slots 4..8 at
/// `BFG_SIZE == 8`, orphaning any rc delta staged to a high slot (a persisted
/// refcount would vanish on reopen).
#[inline]
fn all_slot_indices() -> Vec<usize> {
    (0..BFG_SLOTS).collect()
}

static CONDENSE_BUILD_OUTSIDE_FOLD: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
static CONDENSE_BUILDS_OUTSIDE_FOLD: AtomicU64 = AtomicU64::new(0);

pub fn condense_build_outside_fold_enabled() -> bool {
    CONDENSE_BUILD_OUTSIDE_FOLD.load(Ordering::Relaxed)
}

/// Build a condense's pages before taking `fold_lock.write()` instead of under
/// it (onyx IPC `metadb-condense-outside`). Default OFF until the box A/B.
/// Read per condense, so it flips inside one process.
pub fn set_condense_build_outside_fold_enabled(enabled: bool) {
    CONDENSE_BUILD_OUTSIDE_FOLD.store(enabled, Ordering::Relaxed);
}

/// Condenses whose pages were built outside the fold lock — the switch's
/// self-proof.
pub fn condense_builds_outside_fold() -> u64 {
    CONDENSE_BUILDS_OUTSIDE_FOLD.load(Ordering::Relaxed)
}

struct FoldEpochGuard<'a> {
    epoch: &'a AtomicU64,
}

impl Drop for FoldEpochGuard<'_> {
    fn drop(&mut self) {
        self.epoch.fetch_add(1, Ordering::Release);
    }
}

#[cfg(test)]
struct StageBatchTestHook {
    after_lookup: std::sync::Barrier,
    resume: std::sync::Barrier,
    lookup_count: std::sync::atomic::AtomicUsize,
}

/// Parks a condense after it built its pages outside `fold_lock`, before it
/// takes the lock to publish them.
#[cfg(test)]
struct CondenseBuildTestHook {
    built: std::sync::Barrier,
    resume: std::sync::Barrier,
}

#[cfg(test)]
struct StreamingCheckpointTestHook {
    pause_after_first_chunk: bool,
    after_first_chunk: std::sync::Barrier,
    resume: std::sync::Barrier,
    chunks: std::sync::atomic::AtomicUsize,
    max_chunk_pages: std::sync::atomic::AtomicUsize,
    max_overlay_pages: std::sync::atomic::AtomicUsize,
    page_weaks: Mutex<Vec<std::sync::Weak<crate::page::Page>>>,
    fail_before_write_chunk: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
impl StreamingCheckpointTestHook {
    fn new(pause_after_first_chunk: bool) -> Self {
        Self {
            pause_after_first_chunk,
            after_first_chunk: std::sync::Barrier::new(2),
            resume: std::sync::Barrier::new(2),
            chunks: std::sync::atomic::AtomicUsize::new(0),
            max_chunk_pages: std::sync::atomic::AtomicUsize::new(0),
            max_overlay_pages: std::sync::atomic::AtomicUsize::new(0),
            page_weaks: Mutex::new(Vec::new()),
            fail_before_write_chunk: std::sync::atomic::AtomicUsize::new(usize::MAX),
        }
    }

    fn fail_before_write_chunk(&self, chunk: usize) {
        self.fail_before_write_chunk.store(chunk, Ordering::SeqCst);
    }

    fn before_write(&self) -> Result<()> {
        let chunk = self.chunks.load(Ordering::SeqCst);
        if self.fail_before_write_chunk.load(Ordering::SeqCst) == chunk {
            return Err(MetaDbError::InjectedFault(
                "refcount.streaming_chunk_write.before",
            ));
        }
        Ok(())
    }

    fn capture_staged(&self, staged: &StagedDeltas, overlay_pages: usize) {
        self.max_chunk_pages
            .fetch_max(staged.pages.len(), Ordering::Relaxed);
        self.max_overlay_pages
            .fetch_max(overlay_pages, Ordering::Relaxed);
        self.page_weaks
            .lock()
            .extend(staged.pages.iter().map(|page| Arc::downgrade(&page.sealed)));
    }

    fn after_chunk(&self) {
        if self.chunks.fetch_add(1, Ordering::SeqCst) == 0 && self.pause_after_first_chunk {
            self.after_first_chunk.wait();
            self.resume.wait();
        }
    }
}

#[cfg(test)]
impl StageBatchTestHook {
    fn new() -> Self {
        Self {
            after_lookup: std::sync::Barrier::new(2),
            resume: std::sync::Barrier::new(2),
            lookup_count: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn after_lookup(&self) {
        if self.lookup_count.fetch_add(1, Ordering::SeqCst) == 0 {
            self.after_lookup.wait();
            self.resume.wait();
        }
    }
}

pub struct RcShard {
    /// Pending deltas keyed by BFG ring slot (`bfg & (BFG_SIZE - 1)`). A
    /// commit stamped to BFG `t` merges into `delta_slots[t & (BFG_SIZE - 1)]`;
    /// the sync folds only the Syncing slot. Reads sum across all of the
    /// ring's slots (refcount is cumulative).
    delta_slots: [Mutex<DeltaMap>; BFG_SLOTS],
    pub(super) array: PagedRefcountArray,
    /// Serialises the fold's [publish, clear] inconsistency window
    /// against a *consistent* read ([`Self::get_consistent`]). The fold
    /// (`checkpoint_slots`) installs the folded delta into the array and
    /// only THEN clears the slot, so between the two a `sum_pending` +
    /// `array.get` pair can straddle the fold and double-count the folded
    /// delta — for a net-decref slot that under-counts and `merge_read_or_floor`
    /// floors it to a SPURIOUS 0. The cheap hot read (`get`) tolerates that
    /// (a dedup-hit guard just demotes to a fresh miss, fully reversible),
    /// but the GC reclaim Gate-1 treats rc==0 as proof to IRREVERSIBLY free
    /// the PBA (Gate-2 blockmap reverify is skipped under
    /// `rc_authoritative_reclaim`) → premature free → reuse → read CRC.
    /// The fold takes this in write mode across the in-memory stage + publish +
    /// clear (durable page writes still happen later); the consistent read and
    /// `stage_batch` and single-item `stage` validation take it in read mode.
    /// The cheap single-item `get` path does not touch it.
    fold_lock: parking_lot::RwLock<()>,
    /// Held by every fold that rewrites base pages, across its whole
    /// build → install, so a condense that builds outside `fold_lock` cannot
    /// interleave with another fold of this shard (the pages it builds are a
    /// function of the bases it read). Lock order: `fold_build` → `fold_lock`;
    /// commit staging and reads never take it.
    fold_build: Mutex<()>,
    /// This shard's own `rc_condense_build_outside_fold` (OR-ed with the
    /// process-wide switch).
    condense_outside: std::sync::atomic::AtomicBool,
    /// Sequence for representation moves between `delta_slots` and `array`.
    /// `stage_batch` reads base pages without slot locks, then validates this
    /// under `fold_lock.read()` before accepting the matching slot snapshot.
    fold_epoch: AtomicU64,
    /// v27 (delta-run persist): head pid of this shard's segment-directory chain
    /// as last published (or installed by a cold condense for the caller's commit
    /// to publish), or [`NULL_PAGE`] for an empty directory. Every append /
    /// condense writes a fresh chain (COW, see `segment_dir`). Read into the
    /// manifest by `refresh_manifest_entries`; kept in sync with
    /// [`Self::segment_dir_chain`] (`== chain[0]`).
    durable_segment_dir_head: AtomicU64,
    /// v27: pids of that directory chain (head first) — superseded and freed by
    /// the next rewrite once its manifest is durable. Seeded at open
    /// (`directory_chain_pids`). Guarded by its own mutex (flush / open path).
    segment_dir_chain: Mutex<Vec<PageId>>,
    /// v27: merged net + max-lsn of EVERY un-condensed delta-run segment (the
    /// deltas that were appended to disk instead of folded into the base array).
    /// Reads add this term between the pending slots and the base so rc stays
    /// exact; condense clears it. Mutated ONLY under `fold_lock.write()` +
    /// `FoldEpochGuard` (append merges, condense clears) — the same discipline as
    /// slot publish/clear. Empty (and never locked on the hot read path — see
    /// [`Self::segment_overlay_len`]) whenever persist is off.
    segment_overlay: Mutex<DeltaMap>,
    /// Lock-free mirror of `segment_overlay.len()` (unique PBAs). The hot read /
    /// mutation paths check this atomic FIRST and skip the overlay lock entirely
    /// when it is zero, so a persist-off run takes ZERO new locks (A/B perf-
    /// identity). Updated under the same `fold_lock.write()` as the overlay.
    segment_overlay_len: AtomicUsize,
    /// v27: in-memory mirror of the durable segment directory — one descriptor
    /// per un-condensed segment, in append order (oldest first). The streaming
    /// persist checkpoint pushes; the flush builds the directory chain from it;
    /// condense clears it. Guarded by `fold_lock.write()` on mutation (append /
    /// clear) so it stays consistent with the overlay and slots.
    segment_descriptors: Mutex<Vec<SegmentDescriptor>>,
    #[cfg(test)]
    stage_batch_test_hook: Mutex<Option<Arc<StageBatchTestHook>>>,
    #[cfg(test)]
    streaming_checkpoint_test_hook: Mutex<Option<Arc<StreamingCheckpointTestHook>>>,
    #[cfg(test)]
    condense_build_test_hook: Mutex<Option<Arc<CondenseBuildTestHook>>>,
}

/// Refcount checkpoint carried into the manifest phase. Cold checkpoints keep
/// sealed pages for the global write batch; production streaming checkpoints
/// keep only compact page metadata after writing each bounded chunk. Both carry
/// the page-table snapshots needed by `paged_meta::write_chain`.
pub struct RcCheckpoint {
    pub(super) staged: StagedDeltas,
    /// Streaming hot-path pages after their write CQEs completed. Only compact
    /// allocation metadata remains; page payload Arcs were dropped per chunk.
    streamed_pages: Vec<StagedPageMeta>,
    /// Time this shard checkpoint spent waiting to acquire `fold_lock.write()`.
    /// The lifecycle sums this value across selected shards for one checkpoint.
    fold_lock_wait_us: u64,
    /// Time spent folding array/slot state, excluding streaming page writes.
    /// Starts only after `fold_lock.write()` has been acquired.
    fold_service_us: u64,
    streaming_write_stats: RcStreamingWriteStats,
    delta_shadow_stats: RcDeltaShadowStats,
    streaming: bool,
    /// The slot's drained entries + which slot they came from — restored
    /// by `abort_checkpoint` so a retry redoes the fold.
    drained_deltas: Vec<(Pba, Pending)>,
    /// Slot indices folded by this checkpoint (one for the per-BFG path,
    /// up to four for `begin_checkpoint_all_slots`). Abort restores
    /// `drained_deltas` into the first of these (they were merged on the
    /// way in, so a single restore slot is sufficient and correct — the
    /// next fold re-spreads them is unnecessary because abort only needs
    /// the deltas back in *some* live slot to be re-folded).
    restore_slot: usize,
    /// v27 (persist): the delta-run segment this checkpoint appended, or `None`
    /// for a base-array (shadow / cold) checkpoint. When `Some`, the checkpoint
    /// wrote the segment's data pages durably and published its deltas into the
    /// overlay + descriptor list; the flush builds the directory chain from the
    /// shard's descriptors and stages the head. `abort_checkpoint` un-publishes
    /// the overlay, pops the descriptor, restores the slot, and frees the data
    /// pages (pre-manifest abort only).
    segment: Option<SegmentDescriptor>,
    /// v27 (condense, S3): `Some` when this checkpoint FOLDED every un-condensed
    /// segment + the drained slot(s) into the base array and emptied the segment
    /// directory. The flush commits the new base chain with a NULL directory head
    /// and, after commit, frees the old directory framing + segment data pages.
    /// `abort_checkpoint` un-stages the base, rebuilds the overlay from the still-
    /// durable segments, restores the descriptors + slot (pre-manifest only).
    condensed: Option<CondenseState>,
}

/// Rollback + post-commit bookkeeping for a condense checkpoint.
struct CondenseState {
    /// The segments this condense folded — used to rebuild the overlay on abort
    /// (re-read from the still-durable pages), restore `segment_descriptors`, and
    /// free every segment data page after the commit lands. The directory head is
    /// STABLE (kept, emptied in place), so it is not tracked here for freeing.
    descriptors: Vec<SegmentDescriptor>,
}

impl CondenseState {
    fn segment_pages(&self) -> Vec<PageId> {
        self.descriptors
            .iter()
            .flat_map(|d| d.data_pids.iter().copied())
            .collect()
    }
}

/// Service work completed by the bounded data-page writes of a streaming
/// refcount checkpoint. The lifecycle aggregates these per-shard values into
/// the public `flush_rc_stream_*` metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RcStreamingWriteStats {
    pub calls: u64,
    pub pages: u64,
    pub service_us: u64,
    pub max_chunk_us: u64,
    pub max_chunk_pages: u64,
}

/// Candidate delta-run encoding work completed in shadow mode. These values
/// never describe durable pages; the authoritative paged-array checkpoint runs
/// unchanged in the same cycle.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RcDeltaShadowStats {
    pub runs: u64,
    pub records: u64,
    pub pages: u64,
    pub payload_bytes: u64,
    pub encode_us: u64,
    pub max_encode_us: u64,
    pub verify_us: u64,
    pub max_verify_us: u64,
    pub errors: u64,
}

impl RcDeltaShadowStats {
    pub(crate) fn merge(&mut self, other: Self) {
        self.runs = self.runs.saturating_add(other.runs);
        self.records = self.records.saturating_add(other.records);
        self.pages = self.pages.saturating_add(other.pages);
        self.payload_bytes = self.payload_bytes.saturating_add(other.payload_bytes);
        self.encode_us = self.encode_us.saturating_add(other.encode_us);
        self.max_encode_us = self.max_encode_us.max(other.max_encode_us);
        self.verify_us = self.verify_us.saturating_add(other.verify_us);
        self.max_verify_us = self.max_verify_us.max(other.max_verify_us);
        self.errors = self.errors.saturating_add(other.errors);
    }
}

impl RcStreamingWriteStats {
    fn record_chunk(&mut self, pages: usize, elapsed: Duration) {
        let elapsed_us = elapsed.as_micros().min(u128::from(u64::MAX)) as u64;
        self.calls = self.calls.saturating_add(1);
        self.pages = self.pages.saturating_add(pages as u64);
        self.service_us = self.service_us.saturating_add(elapsed_us);
        self.max_chunk_us = self.max_chunk_us.max(elapsed_us);
        self.max_chunk_pages = self.max_chunk_pages.max(pages as u64);
    }

    pub(crate) fn merge(&mut self, other: Self) {
        self.calls = self.calls.saturating_add(other.calls);
        self.pages = self.pages.saturating_add(other.pages);
        self.service_us = self.service_us.saturating_add(other.service_us);
        self.max_chunk_us = self.max_chunk_us.max(other.max_chunk_us);
        self.max_chunk_pages = self.max_chunk_pages.max(other.max_chunk_pages);
    }
}

impl RcCheckpoint {
    /// Empty checkpoint — fast path when nothing was drained / staged.
    pub fn is_empty(&self) -> bool {
        self.staged.is_empty() && self.streamed_pages.is_empty()
    }

    /// Append sealed pages to a shared write-out vec; lifecycle.rs uses
    /// this to fold refcount writes into the same
    /// `page_store.write_sealed_page_runs` + `sync` as L2P.
    pub fn append_sealed_pages(&self, out: &mut Vec<(PageId, Arc<crate::page::Page>)>) {
        self.staged.append_sealed_pages(out);
    }

    /// Number of delta-map entries the fold processed.
    pub fn drained_deltas_count(&self) -> usize {
        self.drained_deltas.len()
    }

    /// v27: the delta-run segment this persist checkpoint appended (`None` for a
    /// base-array checkpoint).
    pub(crate) fn segment(&self) -> Option<&SegmentDescriptor> {
        self.segment.as_ref()
    }

    /// v27: true iff this checkpoint appended a durable delta-run segment (so the
    /// flush must rewrite the shard's directory in place), even when
    /// [`Self::is_empty`] holds (a persist checkpoint leaves the base untouched).
    #[cfg(test)]
    pub(crate) fn has_segment(&self) -> bool {
        self.segment.is_some()
    }

    /// v27 (S3): true iff this checkpoint CONDENSED — folded every segment into
    /// the base array and emptied the directory in place. The flush rewrites the
    /// (stable) head to an empty directory and frees the folded segment data pages
    /// + any trailing continuation framing after commit.
    pub(crate) fn is_condense(&self) -> bool {
        self.condensed.is_some()
    }

    /// v27 (S3): every segment data page a condense folded — freed by the flush
    /// after the commit lands (the segments are no longer referenced).
    pub(crate) fn condense_segment_pages(&self) -> Vec<PageId> {
        self.condensed
            .as_ref()
            .map_or_else(Vec::new, |c| c.segment_pages())
    }

    /// Number of freshly-allocated data pages this checkpoint produced.
    pub fn fresh_pages_count(&self) -> usize {
        self.staged.pages.iter().filter(|p| p.is_fresh).count()
            + self.streamed_pages.iter().filter(|p| p.is_fresh).count()
    }

    pub fn data_pages_count(&self) -> usize {
        self.staged.pages.len() + self.streamed_pages.len()
    }

    pub(crate) fn streaming_write_stats(&self) -> RcStreamingWriteStats {
        self.streaming_write_stats
    }

    pub(crate) fn delta_shadow_stats(&self) -> RcDeltaShadowStats {
        self.delta_shadow_stats
    }

    pub(crate) fn fold_lock_wait_us(&self) -> u64 {
        self.fold_lock_wait_us
    }

    pub(crate) fn fold_service_us(&self) -> u64 {
        self.fold_service_us
    }

    #[cfg(test)]
    pub(crate) fn fresh_page_ids(&self) -> Vec<(usize, PageId)> {
        self.staged
            .pages
            .iter()
            .filter(|p| p.is_fresh)
            .map(|p| (p.page_idx, p.page_id))
            .chain(
                self.streamed_pages
                    .iter()
                    .filter(|p| p.is_fresh)
                    .map(|p| (p.page_idx, p.page_id)),
            )
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn touched_existing_page_ids(&self) -> Vec<PageId> {
        self.staged
            .pages
            .iter()
            .filter(|p| !p.is_fresh)
            .map(|p| p.page_id)
            .chain(
                self.streamed_pages
                    .iter()
                    .filter(|p| !p.is_fresh)
                    .map(|p| p.page_id),
            )
            .collect()
    }
}

impl RcShard {
    pub fn create(page_store: Arc<PageStore>, page_cache: Arc<PageCache>) -> Result<Self> {
        let array = PagedRefcountArray::create(page_store, page_cache)?;
        Ok(Self::new_with_array(array))
    }

    /// Open an existing shard at `meta_page_id` (read from the manifest).
    pub fn open(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        meta_page_id: PageId,
    ) -> Result<Self> {
        let array = PagedRefcountArray::open(page_store, page_cache, meta_page_id)?;
        Ok(Self::new_with_array(array))
    }

    fn new_with_array(array: PagedRefcountArray) -> Self {
        Self {
            delta_slots: std::array::from_fn(|_| Mutex::new(DeltaMap::new())),
            array,
            fold_lock: parking_lot::RwLock::new(()),
            fold_build: Mutex::new(()),
            condense_outside: std::sync::atomic::AtomicBool::new(false),
            fold_epoch: AtomicU64::new(0),
            durable_segment_dir_head: AtomicU64::new(NULL_PAGE),
            segment_dir_chain: Mutex::new(Vec::new()),
            segment_overlay: Mutex::new(DeltaMap::new()),
            segment_overlay_len: AtomicUsize::new(0),
            segment_descriptors: Mutex::new(Vec::new()),
            #[cfg(test)]
            stage_batch_test_hook: Mutex::new(None),
            #[cfg(test)]
            streaming_checkpoint_test_hook: Mutex::new(None),
            #[cfg(test)]
            condense_build_test_hook: Mutex::new(None),
        }
    }

    pub fn meta_page_id(&self) -> PageId {
        self.array.meta_page_id()
    }

    /// v27: head pid of this shard's delta-run segment-directory chain
    /// ([`NULL_PAGE`] when the directory is empty). Read into the manifest by
    /// `refresh_manifest_entries` so a cold-path commit carries the current head.
    /// Advanced only via [`Self::set_segment_dir_chain`] (which keeps it
    /// `== chain[0]`).
    pub fn durable_segment_dir_head(&self) -> PageId {
        self.durable_segment_dir_head.load(Ordering::Acquire)
    }

    /// v27: snapshot of the directory-chain pids (head first) — the chain the
    /// next COW rewrite supersedes. Empty for an empty directory.
    pub(crate) fn segment_dir_chain_snapshot(&self) -> Vec<PageId> {
        self.segment_dir_chain.lock().clone()
    }

    /// v27: record the directory chain a commit published (or a cold condense
    /// installed, for the caller's commit to publish), keeping
    /// [`Self::durable_segment_dir_head`] (`== chain[0]`) in sync.
    pub(crate) fn set_condense_build_outside_fold(&self, enabled: bool) {
        self.condense_outside.store(enabled, Ordering::Relaxed);
    }

    pub(crate) fn set_segment_dir_chain(&self, chain: Vec<PageId>) {
        let head = chain.first().copied().unwrap_or(NULL_PAGE);
        *self.segment_dir_chain.lock() = chain;
        self.durable_segment_dir_head.store(head, Ordering::Release);
    }

    /// v27: snapshot of the un-condensed segment descriptors (append order,
    /// oldest first). The flush rebuilds the durable directory chain from this
    /// after a persist checkpoint appends its segment.
    pub(crate) fn segment_descriptors_snapshot(&self) -> Vec<SegmentDescriptor> {
        self.segment_descriptors.lock().clone()
    }

    /// v27: number of un-condensed segments (== directory length).
    pub(crate) fn segment_count(&self) -> usize {
        self.segment_descriptors.lock().len()
    }

    /// v27: true when BFG `bfg`'s frozen slot has no pending deltas — an append
    /// would produce an empty segment (no-op), so a Forced sweep condenses the
    /// shard instead of appending.
    pub(crate) fn frozen_slot_is_empty(&self, bfg: Bfg) -> bool {
        self.delta_slots[slot_index(bfg)].lock().is_empty()
    }

    /// v27: unique PBAs currently in the segment overlay (observability gauge).
    pub(crate) fn segment_overlay_entries(&self) -> usize {
        self.segment_overlay_len.load(Ordering::Relaxed)
    }

    /// v27: true when the shard has un-condensed segments in memory (overlay
    /// non-empty OR descriptors present). Used by the verdict-e guard and the
    /// flush's condense-due gate.
    pub(crate) fn has_uncondensed_segments(&self) -> bool {
        !self.overlay_is_empty() || !self.segment_descriptors.lock().is_empty()
    }

    pub(crate) fn warmup_data_pages(&self) -> Result<u64> {
        self.array.warmup_data_pages()
    }

    /// Logical refcount. Sums pending across all of the ring's slots, falls
    /// back to the on-disk array, floors a transient underflow to 0.
    pub fn get(&self, pba: Pba) -> Result<u32> {
        Ok(self.lookup_entry(pba)?.rc)
    }

    /// Batched hot-path lookup for PBAs routed to this shard. Each pending
    /// BFG slot is locked once and backing refcount pages are fetched through
    /// one cache multi-get.
    pub(crate) fn get_many(&self, pbas: &[Pba]) -> Result<Vec<u32>> {
        let bases = self.array.get_many_with_page_lsn(pbas)?;
        let mut net = vec![0i64; pbas.len()];
        let mut max_lsn = vec![0u64; pbas.len()];
        let mut any = vec![false; pbas.len()];
        for slot in &self.delta_slots {
            let slot = slot.lock();
            for (idx, &pba) in pbas.iter().enumerate() {
                if let Some(pending) = slot.get(pba) {
                    net[idx] += pending.delta;
                    max_lsn[idx] = max_lsn[idx].max(pending.last_lsn);
                    any[idx] = true;
                }
            }
        }
        // v27: add the un-condensed-segment overlay term. Unlike `lookup_entry`,
        // `get_many` samples bases FIRST (up top), so a concurrent condense's
        // publish-before-clear can transiently tear here — that is TOLERATED
        // because `get_many` serves the reversible dedup path (a spurious rc tear
        // just demotes a dedup hit to a fresh miss). Behind the emptiness
        // fast-path so a persist-off run takes no new lock.
        if !self.overlay_is_empty() {
            let overlay = self.segment_overlay.lock();
            for (idx, &pba) in pbas.iter().enumerate() {
                if let Some(pending) = overlay.get(pba) {
                    net[idx] += pending.delta;
                    max_lsn[idx] = max_lsn[idx].max(pending.last_lsn);
                    any[idx] = true;
                }
            }
        }
        bases
            .into_iter()
            .enumerate()
            .map(|(idx, (base, _))| {
                if any[idx] {
                    super::merge_read_or_floor(base, net[idx], max_lsn[idx]).map(|entry| entry.rc)
                } else {
                    Ok(base.rc)
                }
            })
            .collect()
    }

    /// Full entry (rc + birth_lsn). Internal use only — public callers
    /// usually want [`get`].
    pub fn get_entry(&self, pba: Pba) -> Result<RcEntry> {
        self.lookup_entry(pba)
    }

    /// Fold-consistent refcount read. Unlike [`get`] (which can straddle a
    /// concurrent fold's [publish, clear] window and transiently double-count
    /// the folded delta — under-counting a net-decref slot to a spurious 0),
    /// this takes `fold_lock` in read mode so it never overlaps the fold's
    /// inconsistency window. The returned rc reflects a coherent
    /// `array.base ⊕ Σ pending` sample. Used by the GC reclaim path, where an
    /// rc==0 misread is irreversible (frees a still-referenced PBA). Costlier
    /// than `get` (a shared lock); keep it on the cold reclaim path, not the
    /// dedup hot path.
    pub fn get_consistent(&self, pba: Pba) -> Result<u32> {
        let _read = self.fold_lock.read();
        Ok(self.lookup_entry(pba)?.rc)
    }

    /// Batched fold-consistent read for PBAs that all route to THIS shard.
    /// Takes `fold_lock` in read mode ONCE for the whole batch and fills
    /// `out[i] = rc(pbas[idxs[i]])` for each `idxs` entry. Equivalent to
    /// calling [`get_consistent`] per PBA, but the lock is amortized: the GC
    /// reclaim gate reads up to a full per-cycle block budget, and a per-PBA
    /// `fold_lock` acquisition (O(pbas)) contended the BFG fold under sustained
    /// reclaim, making reclaim cost super-linear in retired depth. One read
    /// guard per shard bounds the fold-blocking window to this shard's slice.
    /// Consistency is unchanged — even stronger: every PBA in the batch
    /// observes one coherent `array.base ⊕ Σ pending` fold state.
    pub fn get_consistent_into(&self, pbas: &[Pba], idxs: &[usize], out: &mut [u32]) -> Result<()> {
        let _read = self.fold_lock.read();
        for &idx in idxs {
            out[idx] = self.lookup_entry(pbas[idx])?.rc;
        }
        Ok(())
    }

    /// Sum the pending deltas for `pba` across all of the ring's slots. Returns
    /// `(net_delta, max_lsn, any)`. Each slot is read under a brief
    /// individual lock — never holding two at once.
    fn sum_pending(&self, pba: Pba, skip: Option<usize>) -> (i64, Lsn, bool) {
        let mut net: i64 = 0;
        let mut max_lsn: Lsn = 0;
        let mut any = false;
        for (i, slot) in self.delta_slots.iter().enumerate() {
            if Some(i) == skip {
                continue;
            }
            if let Some(p) = slot.lock().get(pba) {
                net += p.delta;
                if p.last_lsn > max_lsn {
                    max_lsn = p.last_lsn;
                }
                any = true;
            }
        }
        (net, max_lsn, any)
    }

    /// True when no un-condensed delta-run segments are in the overlay. A
    /// lock-free atomic read: the hot path skips the overlay mutex entirely when
    /// this holds, so a persist-off run takes ZERO new locks (A/B perf-identity).
    #[inline]
    fn overlay_is_empty(&self) -> bool {
        self.segment_overlay_len.load(Ordering::Relaxed) == 0
    }

    /// Fold this PBA's un-condensed-segment overlay term onto an already-sampled
    /// `(net, max_lsn, any)` pair from the pending slots. VALIDATED ORDERING RULE
    /// (verdict a): an unlocked read must probe slots → overlay → base. A
    /// concurrent persist checkpoint publishes into the overlay BEFORE clearing
    /// the slot, so sampling slots first then overlay yields at-worst an
    /// over-count (the safe direction, floored by `merge_read_or_floor`);
    /// overlay-before-slots could DROP a delta.
    #[inline]
    fn add_overlay_read(&self, pba: Pba, net: i64, max_lsn: Lsn, any: bool) -> (i64, Lsn, bool) {
        if self.overlay_is_empty() {
            return (net, max_lsn, any);
        }
        match self.segment_overlay.lock().get(pba) {
            Some(p) => (net + p.delta, max_lsn.max(p.last_lsn), true),
            None => (net, max_lsn, any),
        }
    }

    fn lookup_entry(&self, pba: Pba) -> Result<RcEntry> {
        // Probe order slots → overlay → base (verdict a). refcount is cumulative,
        // so the effective rc = base ⊕ (Σ slot deltas + overlay net).
        let (net, max_lsn, any) = self.sum_pending(pba, None);
        let (net, max_lsn, any) = self.add_overlay_read(pba, net, max_lsn, any);
        let base = self.array.get(pba)?;
        if !any {
            return Ok(base);
        }
        super::merge_read_or_floor(base, net, max_lsn)
    }

    /// Sample the overlay term `(net, lsn, any)` for each PBA. MUST be called by
    /// a mutation INSIDE its fold-read window (between `fold_epoch` validation
    /// and `drop(fold)`) so a concurrent persist checkpoint — which publishes
    /// into the overlay and clears the slot under `fold_lock.write()` — is atomic
    /// with respect to this sample (verdict b: sampling at merge time, after the
    /// fold guard drops, would see the publish while the slot clear is still
    /// blocked on the held slot guards → double count → spurious underflow →
    /// poison commit). Behind the emptiness fast-path: persist-off ⇒ no lock.
    fn sample_overlay_batch(&self, pbas: &[Pba]) -> Vec<(i64, Lsn, bool)> {
        if self.overlay_is_empty() {
            return vec![(0, 0, false); pbas.len()];
        }
        let overlay = self.segment_overlay.lock();
        pbas.iter()
            .map(|&pba| match overlay.get(pba) {
                Some(p) => (p.delta, p.last_lsn, true),
                None => (0, 0, false),
            })
            .collect()
    }

    /// Single-PBA companion of [`Self::sample_overlay_batch`]; same fold-window
    /// requirement.
    fn sample_overlay_one(&self, pba: Pba) -> (i64, Lsn, bool) {
        if self.overlay_is_empty() {
            return (0, 0, false);
        }
        match self.segment_overlay.lock().get(pba) {
            Some(p) => (p.delta, p.last_lsn, true),
            None => (0, 0, false),
        }
    }

    /// Stage one op into the pending delta for `bfg`'s slot. Returns the
    /// cumulative `(prev_rc, new_rc)` (callers surface `freed_pba` on
    /// `new == 0 && prev > 0`).
    ///
    /// A decref past zero is a benign double-decref — skipped (count
    /// left at its floor) rather than poisoning the commit pipeline.
    /// Overflow (delta >= 0) is fatal.
    pub fn stage(&self, bfg: Bfg, pba: Pba, delta: i64, lsn: Lsn) -> Result<(u32, u32)> {
        self.stage_inner(bfg, pba, delta, lsn, true, false)
    }

    /// Coherently decrement one live reference, or return `(0, 0)` without
    /// recording an underflow when the PBA is already at zero.
    ///
    /// This is the mutation-safe replacement for `get(pba) > 0` followed by
    /// `stage(-1)`: a plain get can tear across checkpoint publish-before-clear
    /// and spuriously return zero, while this decision is made from the same
    /// fold-epoch-validated base+slots snapshot used for the mutation.
    pub(crate) fn stage_decref_if_positive(
        &self,
        bfg: Bfg,
        pba: Pba,
        lsn: Lsn,
    ) -> Result<(u32, u32)> {
        self.stage_inner(bfg, pba, -1, lsn, true, true)
    }

    /// Batch [`Self::stage`] for strictly increasing PBAs routed to this shard.
    /// All four BFG slots and the refcount page table are sampled once, then
    /// the Open-slot deltas are merged under the same lock set. This preserves
    /// per-PBA replay-skip and underflow semantics while eliminating the six
    /// mutex/cache lookups previously paid for every remap action.
    pub(crate) fn stage_batch(
        &self,
        bfg: Bfg,
        actions: &[(Pba, i64)],
        lsn: Lsn,
    ) -> Result<(Vec<(u32, u32)>, RefcountApplyStageTimings)> {
        if actions.is_empty() {
            return Ok((Vec::new(), RefcountApplyStageTimings::default()));
        }
        debug_assert!(
            actions.windows(2).all(|pair| pair[0].0 < pair[1].0),
            "RcShard::stage_batch requires strictly increasing PBAs"
        );

        // Sample by commit LSN, not by PBA. A sampled commit therefore keeps
        // its complete per-shard PBA shape while only about 1/16 commits pay
        // the per-action timestamp cost.
        let sample_breakdown = sample_refcount_breakdown(lsn);
        let pbas: Vec<Pba> = actions.iter().map(|(pba, _)| *pba).collect();
        let open_idx = slot_index(bfg);
        let mut base_page_lookup = Duration::ZERO;
        let mut fold_lock_wait = Duration::ZERO;
        let mut slot_lock_wait = Duration::ZERO;
        let mut base_lookup_attempts = 0u64;
        let mut epoch_retries = 0u64;
        let (bases, mut slots, active_slots, overlay_samples) = loop {
            let epoch_before = self.fold_epoch.load(Ordering::Acquire);
            base_lookup_attempts = base_lookup_attempts.saturating_add(1);
            let lookup_started = sample_breakdown.then(Instant::now);
            let bases = self.array.get_many_sorted_with_page_lsn(&pbas)?;
            base_page_lookup += lookup_started.map_or(Duration::ZERO, |start| start.elapsed());

            #[cfg(test)]
            let test_hook = self.stage_batch_test_hook.lock().clone();
            #[cfg(test)]
            if let Some(hook) = test_hook {
                hook.after_lookup();
            }

            let fold_lock_started = sample_breakdown.then(Instant::now);
            let fold = self.fold_lock.read();
            fold_lock_wait += fold_lock_started.map_or(Duration::ZERO, |start| start.elapsed());
            if self.fold_epoch.load(Ordering::Acquire) != epoch_before {
                epoch_retries = epoch_retries.saturating_add(1);
                drop(fold);
                continue;
            }

            // Acquiring every slot while the fold read guard is held closes
            // the validation-to-snapshot gap. Once the guards are ours, a new
            // checkpoint may publish its array page but cannot clear the
            // corresponding slot until this batch finishes its merge.
            let mut slots = Vec::with_capacity(BFG_SLOTS);
            let slot_lock_started = sample_breakdown.then(Instant::now);
            slots.extend(self.delta_slots.iter().map(|slot| slot.lock()));
            slot_lock_wait += slot_lock_started.map_or(Duration::ZERO, |start| start.elapsed());
            // Every non-empty slot contributes to cumulative RC, including a
            // zero-net entry whose last_lsn suppresses replay skipping. Empty
            // slots are stable while their guards are held. Keep the open slot
            // active even when initially empty because this batch mutates it;
            // the other empty maps cannot gain entries while locked.
            let active_slots = active_slot_mask(&slots, open_idx);
            // v27: sample the overlay INSIDE the fold-read window (verdict b),
            // coherent with the slot snapshot just taken.
            let overlay_samples = self.sample_overlay_batch(&pbas);
            drop(fold);
            break (bases, slots, active_slots, overlay_samples);
        };

        let mut out = Vec::with_capacity(actions.len());
        let mut pending_slot_scan = Duration::ZERO;
        let mut delta_merge = Duration::ZERO;

        if sample_breakdown {
            for (action_idx, &(pba, delta)) in actions.iter().enumerate() {
                let scan_started = Instant::now();
                let (net, max_lsn, any) = scan_active_locked_pending(&slots, active_slots, pba);
                pending_slot_scan += scan_started.elapsed();

                let (base, page_lsn) = bases[action_idx];
                let merge_started = Instant::now();
                let merged = merge_staged_action(
                    &mut slots[open_idx],
                    pba,
                    delta,
                    lsn,
                    true,
                    base,
                    page_lsn,
                    net,
                    max_lsn,
                    any,
                    overlay_samples[action_idx],
                    "stage_batch",
                    false,
                );
                delta_merge += merge_started.elapsed();
                out.push(merged?);
            }
        } else {
            for (action_idx, &(pba, delta)) in actions.iter().enumerate() {
                let (net, max_lsn, any) = scan_active_locked_pending(&slots, active_slots, pba);
                let (base, page_lsn) = bases[action_idx];
                out.push(merge_staged_action(
                    &mut slots[open_idx],
                    pba,
                    delta,
                    lsn,
                    true,
                    base,
                    page_lsn,
                    net,
                    max_lsn,
                    any,
                    overlay_samples[action_idx],
                    "stage_batch",
                    false,
                )?);
            }
        }
        Ok((
            out,
            RefcountApplyStageTimings {
                base_page_lookup,
                fold_lock_wait,
                slot_lock_wait,
                pending_slot_scan,
                delta_merge,
                base_lookup_attempts,
                epoch_retries,
                sampled_pbas: sample_breakdown
                    .then_some(actions.len() as u64)
                    .unwrap_or(0),
            },
        ))
    }

    /// Stage one op into `bfg`'s slot WITHOUT the per-op `page_lsn >= lsn`
    /// replay-skip early-return that [`stage`](Self::stage) applies, for
    /// NON-WAL callers (the snapshot-take root incref / drop decref /
    /// tree-create root +1 relocated from the page header in
    /// `l2p_page_rc`). These ops are not WAL-replayed, so the early-return
    /// (which would skip a delta whose array page is already folded at
    /// `lsn`) is wrong for them — they must always merge.
    ///
    /// `lsn` is still recorded as the delta's `last_lsn` so the FOLD's own
    /// replay-skip (`stage_one_page`: `page_generation >= last_lsn`) keeps
    /// the delta from being double-applied on a checkpoint retry, AND so
    /// the fold actually applies it (a `last_lsn = 0` delta would be
    /// permanently skipped by `page_generation >= 0`). Callers pass a real,
    /// monotone lsn: the snapshot's `created_lsn`, the drop's lsn, or the
    /// volume's `created_lsn` for the create root. Because these ops sit at
    /// or below the next durable `checkpoint_lsn`, raising the array page
    /// generation to `lsn` never poisons a future op (which has a strictly
    /// higher lsn) or a replayed op (which starts above the checkpoint).
    /// Returns `(prev_rc, new_rc)`.
    pub fn stage_unskippable(
        &self,
        bfg: Bfg,
        pba: Pba,
        delta: i64,
        lsn: Lsn,
    ) -> Result<(u32, u32)> {
        self.stage_inner(bfg, pba, delta, lsn, false, false)
    }

    /// Shared body for [`stage`] / [`stage_unskippable`]. `replay_skip`
    /// gates the `!any && page_lsn >= lsn` early-return (on for WAL ops,
    /// off for the non-WAL structural deltas). Returns the cumulative
    /// `(prev_rc, new_rc)`; a decref past zero is a benign double-decref
    /// left at its floor (overflow on `delta >= 0` is fatal).
    fn stage_inner(
        &self,
        bfg: Bfg,
        pba: Pba,
        delta: i64,
        lsn: Lsn,
        replay_skip: bool,
        zero_decref_is_noop: bool,
    ) -> Result<(u32, u32)> {
        let open_idx = slot_index(bfg);
        loop {
            let epoch_before = self.fold_epoch.load(Ordering::Acquire);
            let (base, page_lsn) = self.array.get_with_page_lsn(pba)?;

            #[cfg(test)]
            let test_hook = self.stage_batch_test_hook.lock().clone();
            #[cfg(test)]
            if let Some(hook) = test_hook {
                hook.after_lookup();
            }

            let fold = self.fold_lock.read();
            if self.fold_epoch.load(Ordering::Acquire) != epoch_before {
                drop(fold);
                continue;
            }

            // Close the validation-to-slot-snapshot gap exactly as
            // `stage_batch` does. A checkpoint cannot publish+clear while the
            // read guard is held, and after all slot guards are acquired it
            // cannot clear the matching pending delta until this merge ends.
            let mut slots: Vec<_> = self.delta_slots.iter().map(|slot| slot.lock()).collect();
            // v27: sample the overlay INSIDE the fold-read window (verdict b).
            let overlay_sample = self.sample_overlay_one(pba);
            drop(fold);
            let (net, max_lsn, any) = scan_active_locked_pending(&slots, ALL_SLOT_MASK, pba);
            return merge_staged_action(
                &mut slots[open_idx],
                pba,
                delta,
                lsn,
                replay_skip,
                base,
                page_lsn,
                net,
                max_lsn,
                any,
                overlay_sample,
                "stage",
                zero_decref_is_noop,
            );
        }
    }

    /// Fold ONLY the Syncing slot (`bfg & (BFG_SIZE - 1)`). Caller has frozen the slot
    /// by promoting `bfg` to Syncing (`inflight == 0`). After the fold rc
    /// is durable up to that BFG's `wal_checkpoint` (the slot held exactly
    /// this BFG's deltas), so the flush's `wal_checkpoint.max(prev)`
    /// durable_seq is correct — no separate watermark to record.
    pub fn begin_checkpoint(&self, bfg: Bfg) -> Result<RcCheckpoint> {
        self.checkpoint_slots(&[slot_index(bfg)], false, &[])
    }

    /// v27 DURABLE persist checkpoint. Instead of folding the frozen Syncing
    /// slot into the base array (the amplification we are removing), it appends
    /// a compact delta-run SEGMENT: the drained deltas are sorted by PBA,
    /// encoded to [`PageType::RefcountDeltaRun`] pages, written durably OUTSIDE
    /// `fold_lock` (the hot checkpoint reads/writes NO base page), then — under
    /// one `fold_lock.write()` + epoch window — published into `segment_overlay`
    /// (reads add it), appended to `segment_descriptors` (the directory mirror),
    /// and exact-removed from the slot. Publish-before-clear ⇒ a concurrent read
    /// transiently over-counts (floored), never under-counts. The base array is
    /// folded only at condense (S3).
    ///
    /// Failure is clean: an encode / write error frees any allocated segment
    /// pids and mutates nothing; the (defensive) under-fold validation error
    /// frees the just-written segment pages before returning. The returned
    /// `RcCheckpoint` carries the segment descriptor for the flush to fold into
    /// the shard's directory chain + manifest head; `abort_checkpoint` reverses
    /// the overlay publish / descriptor append / slot clear and frees the pages
    /// if the flush's manifest commit never lands.
    pub(crate) fn begin_checkpoint_streaming_persist(
        &self,
        bfg: Bfg,
        routing_version: u32,
        shard_id: u32,
        covered_lsn_max: Lsn,
    ) -> Result<RcCheckpoint> {
        let _fold_build = self.fold_build.lock();
        let restore_slot = slot_index(bfg);
        // 1. Clone the frozen Syncing slot; sort by PBA (codec requirement).
        let mut drained: Vec<(Pba, Pending)> = {
            let slot = self.delta_slots[restore_slot].lock();
            slot.iter().map(|(pba, pending)| (*pba, *pending)).collect()
        };
        if drained.is_empty() {
            return Ok(self.empty_persist_checkpoint(restore_slot));
        }
        drained.sort_by_key(|(pba, _)| *pba);
        let covered_lsn_min = drained
            .iter()
            .map(|(_, pending)| pending.last_lsn)
            .min()
            .unwrap_or(0);
        // The codec requires every record's `last_lsn <= covered_lsn_max`. The
        // BFG boundary passed in is normally >= every drained last_lsn, but take
        // the max with the actual record maximum so a non-WAL delta (e.g. a
        // structural incref stamped above the boundary) can never fail encode.
        let covered_lsn_max = covered_lsn_max.max(
            drained
                .iter()
                .map(|(_, pending)| pending.last_lsn)
                .max()
                .unwrap_or(0),
        );

        // 2. Encode + allocate pids + write segment pages OUTSIDE fold_lock.
        let context = super::delta_run::DeltaRunContext::for_manifest_routing(
            routing_version,
            shard_id,
            bfg,
            covered_lsn_min,
            covered_lsn_max,
        );
        let (stats, pages) = super::delta_run::encode_run_pages(context, &drained)?;
        let sealed: Vec<Arc<crate::page::Page>> = pages.into_iter().map(Arc::new).collect();
        // `write_segment_pages` frees every pid it allocated on any failure, so a
        // failed append leaks nothing and mutates no in-memory state.
        let data_pids = self.array.write_segment_pages(sealed)?;
        let descriptor = SegmentDescriptor {
            bfg,
            covered_lsn_min,
            covered_lsn_max,
            records: stats.records,
            data_pids,
        };

        // 3. Under fold_lock.write() + epoch: validate → publish overlay →
        //    append descriptor → clear slot (publish-before-clear).
        let fold_lock_wait_started = Instant::now();
        let fold = self.fold_lock.write();
        let fold_lock_wait_us = fold_lock_wait_started
            .elapsed()
            .as_micros()
            .min(u128::from(u64::MAX)) as u64;
        let fold_started = Instant::now();
        let epoch_guard = FoldEpochGuard {
            epoch: &self.fold_epoch,
        };
        let publish_result: Result<()> = (|| {
            // The Syncing slot is frozen (no concurrent inserts). Validate the
            // exact snapshot before mutating anything so a violated BFG
            // invariant frees the segment pages instead of corrupting state.
            {
                let slot = self.delta_slots[restore_slot].lock();
                for &(pba, pending) in &drained {
                    if slot.get(pba) != Some(pending) {
                        return Err(MetaDbError::Corruption(format!(
                            "persist refcount checkpoint slot changed for pba {pba}"
                        )));
                    }
                }
            }
            // Publish: merge drained into the overlay (reads see it now).
            {
                let mut overlay = self.segment_overlay.lock();
                for &(pba, pending) in &drained {
                    overlay.merge_pending(pba, pending);
                }
                self.segment_overlay_len
                    .store(overlay.len(), Ordering::Release);
            }
            // Append the descriptor to the in-memory directory mirror.
            self.segment_descriptors.lock().push(descriptor.clone());
            // Clear: exact-remove from the (validated, frozen) slot.
            {
                let mut slot = self.delta_slots[restore_slot].lock();
                for &(pba, pending) in &drained {
                    if slot.remove(pba) != Some(pending) {
                        // Cannot happen after a passing validation on a frozen
                        // slot; treat as corruption.
                        return Err(MetaDbError::Corruption(format!(
                            "persist refcount checkpoint failed exact removal for pba {pba}"
                        )));
                    }
                }
            }
            Ok(())
        })();
        drop(epoch_guard);
        drop(fold);
        let fold_service_us = fold_started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64;

        if let Err(err) = publish_result {
            // Validation happens before the overlay/descriptor/slot mutations, so
            // on this (defensive) error nothing in-memory changed — just free the
            // durable segment pages we wrote in step 2.
            self.array.free_segment_pages(&descriptor.data_pids);
            return Err(err);
        }

        Ok(RcCheckpoint {
            staged: StagedDeltas {
                pages: Vec::new(),
                max_lsn: 0,
            },
            streamed_pages: Vec::new(),
            fold_lock_wait_us,
            fold_service_us,
            streaming_write_stats: RcStreamingWriteStats::default(),
            delta_shadow_stats: RcDeltaShadowStats::default(),
            streaming: true,
            drained_deltas: drained,
            restore_slot,
            segment: Some(descriptor),
            condensed: None,
        })
    }

    /// Empty persist checkpoint — nothing drained this cycle. The base array +
    /// segment directory are untouched.
    fn empty_persist_checkpoint(&self, restore_slot: usize) -> RcCheckpoint {
        RcCheckpoint {
            staged: StagedDeltas {
                pages: Vec::new(),
                max_lsn: 0,
            },
            streamed_pages: Vec::new(),
            fold_lock_wait_us: 0,
            fold_service_us: 0,
            streaming_write_stats: RcStreamingWriteStats::default(),
            delta_shadow_stats: RcDeltaShadowStats::default(),
            streaming: true,
            drained_deltas: Vec::new(),
            restore_slot,
            segment: None,
            condensed: None,
        }
    }

    /// v27 (S3) DURABLE condense: fold every un-condensed segment + the drained
    /// target slot(s) back into the base array and empty the segment directory.
    /// The segments are re-read from disk oldest→newest (their run order is
    /// authoritative — the merged overlay is LOSSY across zero-crossings) and
    /// concatenated ahead of the drained slot deltas into ONE
    /// `stage_deltas_in_memory_preserving`. Base publish → overlay clear → slot
    /// clear → descriptor clear happen atomically under one `fold_lock.write()` +
    /// epoch so `get_consistent` never straddles. `slots` is the frozen Syncing
    /// slot (hot) or all of the ring's slots (cold / open-replay).
    ///
    /// The stage is ALWAYS `force=false` (replay-skip on): a crash between the
    /// base fold and the manifest commit leaves the segments still anchored by
    /// the OLD manifest, so open re-condenses — but the folded base pages now
    /// carry `generation >= record.last_lsn`, so the replay-skip drops the
    /// already-applied records (idempotent). A `force=true` fold would re-apply
    /// them → double count. There are no force-increfs in persist mode (snapshot
    /// roots flow through the BFG slot into segments), so `force=false` loses
    /// nothing.
    pub(crate) fn condense(&self, slots: &[usize]) -> Result<RcCheckpoint> {
        const FORCE: bool = false;
        let _fold_build = self.fold_build.lock();
        let restore_slot = slots[0];
        // Read every segment page oldest→newest OUTSIDE fold_lock; decode + concat
        // in run order. The segments are immutable + durable, so no lock needed.
        let descriptors = self.segment_descriptors.lock().clone();
        let mut records = self.read_segments(&descriptors)?;
        // Snapshot the drained slot(s) — appended AFTER the segments (newest).
        let mut drained_slots: Vec<(Pba, Pending)> = Vec::new();
        for &i in slots {
            let slot = self.delta_slots[i].lock();
            for (pba, pending) in slot.iter() {
                drained_slots.push((*pba, *pending));
            }
        }
        records.extend(drained_slots.iter().copied());

        if records.is_empty() {
            // No segments and empty slots — nothing to fold; the stable directory
            // head is already empty (the flush skips a rewrite for this cycle).
            return Ok(self.empty_condense_checkpoint(restore_slot));
        }

        // A condense rewrites the whole table (~2 s per shard on the box), and
        // every commit's RC stage on this shard waits for `fold_lock` behind
        // it. Its inputs — the durable segments and the frozen Syncing slot —
        // are immutable, and `fold_build` keeps every other fold of this shard
        // out, so the pages can be built before the lock; only publishing them
        // and the clears below need it. A build error moves nothing.
        let prebuilt = if condense_build_outside_fold_enabled()
            || self.condense_outside.load(Ordering::Relaxed)
        {
            Some(self.array.build_staged_deltas(&mut records, FORCE, &[])?)
        } else {
            None
        };
        #[cfg(test)]
        if prebuilt.is_some()
            && let Some(hook) = self.condense_build_test_hook.lock().clone()
        {
            hook.built.wait();
            hook.resume.wait();
        }

        // Fold under one fold_lock.write()+epoch: base publish → overlay clear →
        // slot clear → descriptor clear (atomic vs `get_consistent`).
        let fold_lock_wait_started = Instant::now();
        let fold = self.fold_lock.write();
        let fold_lock_wait_us = fold_lock_wait_started
            .elapsed()
            .as_micros()
            .min(u128::from(u64::MAX)) as u64;
        let fold_started = Instant::now();
        let epoch_guard = FoldEpochGuard {
            epoch: &self.fold_epoch,
        };
        let outside = prebuilt.is_some();
        let staged = match prebuilt {
            Some(staged) => {
                self.array.publish_staged_deltas(&staged);
                staged
            }
            None => match self
                .array
                .stage_deltas_in_memory_preserving(&mut records, FORCE, &[])
            {
                Ok(staged) => staged,
                Err(err) => {
                    // No in-memory move happened yet (overlay / slots /
                    // descriptors untouched); release the fold and propagate.
                    drop(epoch_guard);
                    drop(fold);
                    return Err(err);
                }
            },
        };
        // Base is published into the array's staged_overlay. Now drop the segment
        // overlay + descriptors + slots — every segment delta is folded into base.
        {
            let mut overlay = self.segment_overlay.lock();
            *overlay = DeltaMap::new();
            self.segment_overlay_len.store(0, Ordering::Release);
        }
        self.segment_descriptors.lock().clear();
        for &i in slots {
            *self.delta_slots[i].lock() = DeltaMap::new();
        }
        drop(epoch_guard);
        drop(fold);
        let fold_service_us = fold_started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64;
        if outside {
            self.array.seed_staged_deltas(&staged);
            CONDENSE_BUILDS_OUTSIDE_FOLD.fetch_add(1, Ordering::Relaxed);
        }

        Ok(RcCheckpoint {
            staged,
            streamed_pages: Vec::new(),
            fold_lock_wait_us,
            fold_service_us,
            streaming_write_stats: RcStreamingWriteStats::default(),
            delta_shadow_stats: RcDeltaShadowStats::default(),
            streaming: false,
            drained_deltas: drained_slots,
            restore_slot,
            segment: None,
            condensed: Some(CondenseState { descriptors }),
        })
    }

    /// v27 (S3): seed the shard's un-condensed segment state from the manifest
    /// at open by reading its directory chain. Returns the segment count. Called
    /// before [`Self::condense_for_open`], which folds them into the base.
    pub fn load_segments_from_directory(&self, head: PageId) -> Result<usize> {
        if head == NULL_PAGE {
            self.set_segment_dir_chain(Vec::new());
            return Ok(0);
        }
        let page_store = self.array.page_store();
        let descriptors = super::segment_dir::read_directory_chain(page_store, head)?;
        let count = descriptors.len();
        // Cache the framing pids so a later in-place rewrite reuses the head +
        // continuations (sets `durable_segment_dir_head == chain[0] == head`).
        let chain = super::segment_dir::directory_chain_pids(page_store, head)?;
        self.set_segment_dir_chain(chain);
        *self.segment_descriptors.lock() = descriptors;
        // The overlay stays empty until somebody reads (`show_loaded_segments`).
        Ok(count)
    }

    /// Makes the loaded segments count in what this shard reads, as at runtime,
    /// until [`Self::condense_for_open`] folds them into the base. A replay in
    /// between needs that: with a block's +1 in a segment, it would see 0 and
    /// drop the block's -1 as one too many.
    pub fn show_loaded_segments(&self) -> Result<()> {
        let descriptors = self.segment_descriptors.lock().clone();
        let records = self.read_segments(&descriptors)?;
        let mut overlay = self.segment_overlay.lock();
        for (pba, pending) in records {
            overlay.merge_pending(pba, pending);
        }
        self.segment_overlay_len
            .store(overlay.len(), Ordering::Release);
        Ok(())
    }

    /// The records of `segments`, oldest first.
    fn read_segments(&self, segments: &[SegmentDescriptor]) -> Result<Vec<(Pba, Pending)>> {
        let mut records: Vec<(Pba, Pending)> = Vec::new();
        for seg in segments {
            let pages = self.array.read_segment_pages(&seg.data_pids)?;
            if pages.len() != seg.data_pids.len() {
                return Err(MetaDbError::Corruption(format!(
                    "refcount segment: page read count {} != {} pids",
                    pages.len(),
                    seg.data_pids.len()
                )));
            }
            for (pid, page) in seg.data_pids.iter().zip(pages.iter()) {
                records.extend(super::delta_run::decode_run_page(page, *pid)?.records);
            }
        }
        Ok(records)
    }

    /// v27 (S3) condense-on-open: fold this shard's loaded segments into the
    /// base array (COW base pages + a fresh page map, installed in memory) and
    /// drop the segment directory (head → NULL), so the caller's next manifest
    /// commit publishes the folded base with no segments. Returns the pages the
    /// caller must free ONLY AFTER that commit lands: the folded segments' data
    /// pages and the old directory chain — plus the highest page generation the
    /// fold stamped (the folded records' max `last_lsn`), which the caller's
    /// LSN frontier must cover so the stage-time replay-skip never mistakes a
    /// new op for an applied one. A crash before the commit reopens the
    /// still-published segments + base and re-condenses from scratch.
    pub fn condense_for_open(&self) -> Result<(Vec<PageId>, Lsn)> {
        let ckpt = self.condense(&all_slot_indices())?;
        let max_lsn = ckpt.staged.max_lsn;
        let mut free_pages = ckpt.condense_segment_pages();
        if !ckpt.staged.is_empty() {
            self.write_cold_fold(&ckpt.staged)?;
        }
        // Descriptors were cleared by `condense`: an empty directory is a NULL
        // head. The old chain stays published until the caller's commit.
        free_pages.extend(self.segment_dir_chain_snapshot());
        self.set_segment_dir_chain(Vec::new());
        Ok((free_pages, max_lsn))
    }

    /// Condense with nothing to fold — still empties any stale directory head.
    fn empty_condense_checkpoint(&self, restore_slot: usize) -> RcCheckpoint {
        RcCheckpoint {
            staged: StagedDeltas {
                pages: Vec::new(),
                max_lsn: 0,
            },
            streamed_pages: Vec::new(),
            fold_lock_wait_us: 0,
            fold_service_us: 0,
            streaming_write_stats: RcStreamingWriteStats::default(),
            delta_shadow_stats: RcDeltaShadowStats::default(),
            streaming: false,
            drained_deltas: Vec::new(),
            restore_slot,
            segment: None,
            condensed: Some(CondenseState {
                descriptors: Vec::new(),
            }),
        }
    }

    /// Production threads-on refcount checkpoint. The frozen Syncing slot is
    /// folded in bounded data-page chunks. Each chunk performs the in-memory
    /// publish + exact slot removal under `fold_lock.write()`, then writes its
    /// sealed pages outside the lock and drops every payload Arc as soon as the
    /// write CQEs complete. The checkpoint retained by the manifest phase is
    /// compact metadata only.
    pub(crate) fn begin_checkpoint_streaming(&self, bfg: Bfg) -> Result<RcCheckpoint> {
        self.begin_checkpoint_streaming_shadow(bfg, 26, u32::MAX, 0, false)
    }

    pub(crate) fn begin_checkpoint_streaming_shadow(
        &self,
        bfg: Bfg,
        routing_version: u32,
        shard_id: u32,
        covered_lsn_max: Lsn,
        delta_shadow_enabled: bool,
    ) -> Result<RcCheckpoint> {
        self.begin_checkpoint_streaming_capped_shadow(
            bfg,
            STAGE_BASE_READ_BATCH_PAGES,
            routing_version,
            shard_id,
            covered_lsn_max,
            delta_shadow_enabled,
        )
    }

    fn begin_checkpoint_streaming_capped(
        &self,
        bfg: Bfg,
        max_unique_pages: usize,
    ) -> Result<RcCheckpoint> {
        self.begin_checkpoint_streaming_capped_shadow(bfg, max_unique_pages, 26, u32::MAX, 0, false)
    }

    fn begin_checkpoint_streaming_capped_shadow(
        &self,
        bfg: Bfg,
        max_unique_pages: usize,
        routing_version: u32,
        shard_id: u32,
        covered_lsn_max: Lsn,
        delta_shadow_enabled: bool,
    ) -> Result<RcCheckpoint> {
        let _fold_build = self.fold_build.lock();
        let restore_slot = slot_index(bfg);
        let mut drained: Vec<(Pba, Pending)> = {
            let slot = self.delta_slots[restore_slot].lock();
            slot.iter().map(|(pba, pending)| (*pba, *pending)).collect()
        };
        if drained.is_empty() {
            return Ok(RcCheckpoint {
                staged: StagedDeltas {
                    pages: Vec::new(),
                    max_lsn: 0,
                },
                streamed_pages: Vec::new(),
                fold_lock_wait_us: 0,
                fold_service_us: 0,
                streaming_write_stats: RcStreamingWriteStats::default(),
                delta_shadow_stats: RcDeltaShadowStats::default(),
                streaming: true,
                drained_deltas: Vec::new(),
                restore_slot,
                segment: None,
                condensed: None,
            });
        }

        let delta_shadow_stats = if delta_shadow_enabled {
            let started = Instant::now();
            // Exact key ordering is part of the candidate format. Its cost is
            // deliberately included in encode_us. The disabled path below
            // retains the legacy page-index-only sort verbatim.
            drained.sort_by_key(|(pba, _)| *pba);
            let covered_lsn_min = drained
                .iter()
                .map(|(_, pending)| pending.last_lsn)
                .min()
                .unwrap_or(0);
            let context = super::delta_run::DeltaRunContext::for_manifest_routing(
                routing_version,
                shard_id,
                bfg,
                covered_lsn_min,
                covered_lsn_max,
            );
            match super::delta_run::measure_shadow_run_with_context(context, &drained) {
                Ok(measured) => {
                    let total_us = started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64;
                    let encode_us = total_us.saturating_sub(measured.verify_us);
                    RcDeltaShadowStats {
                        runs: 1,
                        records: measured.records,
                        pages: measured.pages,
                        payload_bytes: measured.payload_bytes,
                        encode_us,
                        max_encode_us: encode_us,
                        verify_us: measured.verify_us,
                        max_verify_us: measured.verify_us,
                        errors: 0,
                    }
                }
                Err(err) => {
                    let encode_us = started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64;
                    tracing::warn!(
                        shard_id,
                        bfg,
                        covered_lsn_max,
                        error = %err,
                        "refcount delta-run shadow encoding failed; continuing authoritative checkpoint"
                    );
                    RcDeltaShadowStats {
                        encode_us,
                        max_encode_us: encode_us,
                        errors: 1,
                        ..RcDeltaShadowStats::default()
                    }
                }
            }
        } else {
            drained.sort_by_key(|(pba, _)| (*pba as usize) / ENTRIES_PER_PAGE);
            RcDeltaShadowStats::default()
        };
        let max_unique_pages = max_unique_pages.max(1);
        let mut cursor = 0;
        let mut streamed_pages = Vec::new();
        let mut fold_lock_wait_us = 0u64;
        let mut fold_service_us = 0u64;
        let mut streaming_write_stats = RcStreamingWriteStats::default();

        #[cfg(test)]
        let test_hook = self.streaming_checkpoint_test_hook.lock().clone();

        while cursor < drained.len() {
            let mut end = cursor;
            let mut page_count = 0;
            while end < drained.len() && page_count < max_unique_pages {
                let page_idx = (drained[end].0 as usize) / ENTRIES_PER_PAGE;
                page_count += 1;
                end += 1;
                while end < drained.len()
                    && (drained[end].0 as usize) / ENTRIES_PER_PAGE == page_idx
                {
                    end += 1;
                }
            }

            let fold_lock_wait_started = Instant::now();
            let fold = self.fold_lock.write();
            fold_lock_wait_us = fold_lock_wait_us.saturating_add(
                fold_lock_wait_started
                    .elapsed()
                    .as_micros()
                    .min(u128::from(u64::MAX)) as u64,
            );
            let fold_started = Instant::now();
            let epoch_guard = FoldEpochGuard {
                epoch: &self.fold_epoch,
            };

            let staged_result = (|| {
                // The Syncing slot is frozen. Validate the exact snapshot before
                // publishing so a violated BFG invariant cannot make us delete a
                // newer or unrelated pending delta.
                {
                    let slot = self.delta_slots[restore_slot].lock();
                    for &(pba, pending) in &drained[cursor..end] {
                        if slot.get(pba) != Some(pending) {
                            return Err(MetaDbError::Corruption(format!(
                                "streaming refcount checkpoint slot changed for pba {pba}"
                            )));
                        }
                    }
                }

                // `stage_deltas_in_memory_preserving` is failure-atomic for this
                // chunk: on error it removes every overlay/fresh reservation it
                // published. The slot is still intact until the call succeeds.
                let staged = self.array.stage_deltas_in_memory_preserving(
                    &mut drained[cursor..end],
                    false,
                    &[],
                )?;

                let mut slot = self.delta_slots[restore_slot].lock();
                let mut removed = Vec::with_capacity(end - cursor);
                for &(pba, pending) in &drained[cursor..end] {
                    match slot.remove(pba) {
                        Some(actual) if actual == pending => removed.push((pba, actual)),
                        actual => {
                            if let Some(actual) = actual {
                                slot.merge_pending(pba, actual);
                            }
                            for (removed_pba, removed_pending) in removed {
                                slot.merge_pending(removed_pba, removed_pending);
                            }
                            drop(slot);
                            self.array.abort_staged_deltas(&staged, 0);
                            return Err(MetaDbError::Corruption(format!(
                                "streaming refcount checkpoint failed exact removal for pba {pba}"
                            )));
                        }
                    }
                }
                drop(slot);
                Ok(staged)
            })();
            drop(epoch_guard);
            drop(fold);
            fold_service_us =
                fold_service_us.saturating_add(
                    fold_started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64,
                );

            let staged = match staged_result {
                Ok(staged) => staged,
                Err(err) => {
                    self.abort_partial_streamed_fresh_pages(
                        restore_slot,
                        &drained,
                        &streamed_pages,
                    );
                    return Err(err);
                }
            };

            #[cfg(test)]
            if let Some(hook) = &test_hook {
                hook.capture_staged(&staged, self.array.staged_overlay_len());
            }

            // PageStore waits for all write CQEs before returning. Keep the
            // overlay through that wait, then remove it so this chunk's Arcs
            // can be dropped before the next chunk is built.
            // On write error this chunk has already been published and removed
            // from the frozen slot. It is deliberately not reconstructed in
            // place: the enclosing sync cycle poisons persistence, and every
            // subsequent non-empty commit/forced sync fails until restart.
            // Recovery starts from the prior manifest and replays the WAL.
            // The still-published overlay retains at most this bounded chunk.
            let write_started = Instant::now();
            #[cfg(test)]
            let write_result = match &test_hook {
                Some(hook) => hook
                    .before_write()
                    .and_then(|()| self.array.write_staged_page_runs(&staged)),
                None => self.array.write_staged_page_runs(&staged),
            };
            #[cfg(not(test))]
            let write_result = self.array.write_staged_page_runs(&staged);
            if let Err(err) = write_result {
                streamed_pages.extend(staged.compact_pages());
                self.abort_partial_streamed_fresh_pages(restore_slot, &drained, &streamed_pages);
                return Err(err);
            }
            streaming_write_stats.record_chunk(staged.pages.len(), write_started.elapsed());
            let compact = staged.compact_pages();
            self.array.clear_staged(&staged);
            streamed_pages.extend(compact);
            drop(staged);

            #[cfg(test)]
            if let Some(hook) = &test_hook {
                hook.after_chunk();
            }

            cursor = end;
        }

        Ok(RcCheckpoint {
            staged: StagedDeltas {
                pages: Vec::new(),
                max_lsn: 0,
            },
            streamed_pages,
            fold_lock_wait_us,
            fold_service_us,
            streaming_write_stats,
            delta_shadow_stats,
            streaming: true,
            drained_deltas: drained,
            restore_slot,
            segment: None,
            condensed: None,
        })
    }

    /// A streaming sample can fail after earlier chunks completed their data
    /// writes but before the page map was built. Fresh-hole and COW pages are
    /// unreachable from the published map: detach + free them and restore
    /// their deltas to the frozen slot. A private page rewritten in place keeps
    /// its folded bytes (and its deltas stay consumed).
    fn abort_partial_streamed_fresh_pages(
        &self,
        restore_slot: usize,
        drained: &[(Pba, Pending)],
        pages: &[StagedPageMeta],
    ) {
        let mut fresh_page_idxs: Vec<usize> = pages
            .iter()
            .filter(|page| page.revertible())
            .map(|page| page.page_idx)
            .collect();
        if fresh_page_idxs.is_empty() {
            return;
        }
        fresh_page_idxs.sort_unstable();
        fresh_page_idxs.dedup();

        let fold = self.fold_lock.write();
        let epoch_guard = FoldEpochGuard {
            epoch: &self.fold_epoch,
        };
        self.array.abort_streamed_fresh_pages(pages, 0);
        let mut slot = self.delta_slots[restore_slot].lock();
        for &(pba, pending) in drained {
            let page_idx = (pba as usize) / ENTRIES_PER_PAGE;
            if fresh_page_idxs.binary_search(&page_idx).is_ok() && slot.get(pba).is_none() {
                slot.merge_pending(pba, pending);
            }
        }
        drop(slot);
        drop(epoch_guard);
        drop(fold);
    }

    /// Like [`Self::begin_checkpoint`] but additionally force-increfs
    /// `force_increfs` (an unconditional `+1` that always applies and does
    /// NOT raise any data page's generation). Used by the L2P-page-rc fold for
    /// snapshot-root increfs: the incref rides this cycle's page-rc checkpoint,
    /// durable atomically with the manifest commit that records the
    /// `SnapshotEntry`. See
    /// [`PagedRefcountArray::stage_deltas_in_memory_with_force_increfs`].
    pub fn begin_checkpoint_with_increfs(
        &self,
        bfg: Bfg,
        force_increfs: &[Pba],
    ) -> Result<RcCheckpoint> {
        self.checkpoint_slots(&[slot_index(bfg)], false, force_increfs)
    }

    /// Fold every slot. Used by the threads-OFF inline flush and by
    /// recovery's post-replay path (rc analogue of
    /// `force_compact_l2p_buffers`). `force` bypasses the per-fold
    /// replay-skip — `true` only on the cold `RcShard::flush` lifecycle
    /// path (see [`PagedRefcountArray::stage_deltas_in_memory_force`]);
    /// the hot run_sync_cycle drainer passes `false`.
    pub fn begin_checkpoint_all_slots(&self, force: bool) -> Result<RcCheckpoint> {
        self.checkpoint_slots(&all_slot_indices(), force, &[])
    }

    /// All-slot fold (threads-OFF inline flush) that also force-increfs
    /// `force_increfs` — the threads-off analogue of
    /// [`Self::begin_checkpoint_with_increfs`].
    pub fn begin_checkpoint_all_slots_with_increfs(
        &self,
        force: bool,
        force_increfs: &[Pba],
    ) -> Result<RcCheckpoint> {
        self.checkpoint_slots(&all_slot_indices(), force, force_increfs)
    }

    /// Shared fold body (publish-before-clear). `force_increfs` is the
    /// unconditional-`+1` set (snapshot-root incref) folded alongside the
    /// drained slot deltas — see [`Self::begin_checkpoint_with_increfs`].
    fn checkpoint_slots(
        &self,
        slots: &[usize],
        force: bool,
        force_increfs: &[Pba],
    ) -> Result<RcCheckpoint> {
        let _fold_build = self.fold_build.lock();
        // v27 (verdict e pt 1): force-increfs (the snapshot-root incref) must
        // never ride a persist-mode fold — in persist mode snapshot roots flow
        // through `stage_unskippable` into the BFG slot and then into segments,
        // so a non-empty `force_increfs` here means a caller mixed the two paths.
        // Guard on segment presence (only non-empty under persist).
        debug_assert!(
            force_increfs.is_empty()
                || (self.segment_overlay_len.load(Ordering::Relaxed) == 0
                    && self.durable_segment_dir_head.load(Ordering::Relaxed) == NULL_PAGE),
            "force-increfs are unsupported in persist mode (snapshot roots ride the BFG slot)"
        );
        // Snapshot (clone) the slot contents — publish-before-clear: we
        // fold into the array first and clear the slot only after, so a
        // concurrent cumulative read can transiently over-count but never
        // under-count.
        let restore_slot = slots[0];
        let mut drained: Vec<(Pba, Pending)> = Vec::new();
        for &i in slots {
            let slot = self.delta_slots[i].lock();
            for (pba, pending) in slot.iter() {
                drained.push((*pba, *pending));
            }
        }

        if drained.is_empty() && force_increfs.is_empty() {
            return Ok(RcCheckpoint {
                staged: StagedDeltas {
                    pages: Vec::new(),
                    max_lsn: 0,
                },
                streamed_pages: Vec::new(),
                fold_lock_wait_us: 0,
                fold_service_us: 0,
                streaming_write_stats: RcStreamingWriteStats::default(),
                delta_shadow_stats: RcDeltaShadowStats::default(),
                streaming: false,
                drained_deltas: Vec::new(),
                restore_slot,
                segment: None,
                condensed: None,
            });
        }

        // The [publish, clear] span below is the only window where the
        // array and the slots disagree (array folded, slot not yet cleared).
        // Hold `fold_lock` in write mode across it so a concurrent
        // `get_consistent` can never observe that torn state (the cheap `get`
        // still can, by design — see the field doc). Durable page writes happen
        // later, outside this lock. Building staged pages may still need base
        // reads, which is why `stage_batch` never holds the read side across its
        // own base-page lookup.
        let fold_lock_wait_started = Instant::now();
        let fold = self.fold_lock.write();
        let fold_lock_wait_us = fold_lock_wait_started
            .elapsed()
            .as_micros()
            .min(u128::from(u64::MAX)) as u64;
        let fold_started = Instant::now();
        // Declared after `fold`, so `?` paths bump the epoch before releasing
        // the write guard. Readers can never validate a partially-moved view.
        let epoch_guard = FoldEpochGuard {
            epoch: &self.fold_epoch,
        };

        // Fold + publish into the array (cache + page_table) WITHOUT
        // clearing the slots yet. `force` (cold lifecycle flush) applies
        // every delta despite the per-page replay-skip generation guard;
        // `force_increfs` is the always-apply / no-gen-bump snapshot incref.
        let staged =
            self.array
                .stage_deltas_in_memory_preserving(&mut drained, force, force_increfs)?;

        // Publish is visible now; clear the folded slots. They are frozen
        // (Syncing / threads-off quiesce) so a fresh `DeltaMap` discards
        // exactly what we folded with no risk of dropping a concurrent
        // insert.
        for &i in slots {
            *self.delta_slots[i].lock() = DeltaMap::new();
        }
        drop(epoch_guard);
        drop(fold);
        let fold_service_us = fold_started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64;

        Ok(RcCheckpoint {
            staged,
            streamed_pages: Vec::new(),
            fold_lock_wait_us,
            fold_service_us,
            streaming_write_stats: RcStreamingWriteStats::default(),
            delta_shadow_stats: RcDeltaShadowStats::default(),
            streaming: false,
            drained_deltas: drained,
            restore_slot,
            segment: None,
            condensed: None,
        })
    }

    /// Build this shard's page-map checkpoint for every table change since
    /// the last build (data pages COW'd or allocated by folds). `None` when
    /// the map is unchanged — e.g. a delta-run append, which touches no base
    /// page. The caller writes the sealed pages with its batch, then
    /// [`Self::install_map`]s; the new root goes into the manifest.
    pub fn build_map(&self) -> Result<Option<crate::refcount::array::RcMapCheckpoint>> {
        self.array.build_map()
    }

    /// Install a written map checkpoint (see [`PagedRefcountArray::install_map`]).
    pub fn install_map(&self, ckpt: crate::refcount::array::RcMapCheckpoint) {
        self.array.install_map(ckpt);
    }

    /// Discard a built map checkpoint that was not written.
    pub fn abort_map(&self, ckpt: crate::refcount::array::RcMapCheckpoint) {
        self.array.abort_map(ckpt);
    }

    /// A manifest naming `root` for this shard is durable: return the pids
    /// to free (see [`PagedRefcountArray::published`]).
    pub fn published(&self, root: PageId) -> Vec<PageId> {
        self.array.published(root)
    }

    /// What [`Self::published`]`(root)` will release, without releasing it.
    pub fn pending_superseded(&self, root: PageId) -> Vec<PageId> {
        self.array.pending_superseded(root)
    }

    /// Upper bound on the fresh pages a condense of this shard allocates: its
    /// data pages (a sparse table's holes cost nothing).
    pub(crate) fn condense_page_estimate(&self) -> usize {
        self.array.allocated_data_pages()
    }

    /// [`Self::published`] + free the released pids (best-effort: a failed
    /// free only leaks, reclaimed on a later open).
    pub fn release_published(&self, root: PageId, generation: Lsn) {
        let pids = self.published(root);
        self.array.free_released(&pids, generation);
    }

    /// Write the folded base pages + map of a cold (non-sync-cycle) fold and
    /// install the map. The caller's manifest commit then publishes it.
    fn write_cold_fold(&self, staged: &StagedDeltas) -> Result<()> {
        self.array.write_staged_pages(staged)?;
        if let Some(map) = self.build_map()? {
            if let Err(err) = self
                .array
                .page_store()
                .write_sealed_page_runs(map.sealed().to_vec())
            {
                self.abort_map(map);
                return Err(err);
            }
            self.install_map(map);
        }
        Ok(())
    }

    /// Drop the dirty-staged overlay entries for `ckpt`'s pages. The
    /// flush hot path MUST call this once `write_sealed_page_runs` +
    /// `page_store.sync()` have made the staged bytes durable; until
    /// then the overlay is what protects concurrent rc reads from the
    /// evictable-LRU / unwritten-disk window (see
    /// `PagedRefcountArray`'s `staged_overlay` doc). The cold path
    /// (`RcShard::flush` → `write_staged_pages`) clears internally.
    pub fn mark_staged_durable(&self, ckpt: &RcCheckpoint) {
        self.array.clear_staged(&ckpt.staged);
    }

    /// Roll back a checkpoint only while the global page write has not started.
    /// Cold checkpoints retain their page Arcs and restore every delta.
    /// Streaming checkpoints have already completed their data-page writes,
    /// but their stable meta-chain is still old at this phase: existing pages
    /// remain folded, while unreachable fresh pages can be freed and restored
    /// from compact metadata. Post-write errors must retain authority instead.
    pub fn abort_checkpoint(&self, ckpt: RcCheckpoint, free_lsn: Lsn) {
        let _fold_build = self.fold_build.lock();
        // v27 condense abort (pre-manifest only). Un-stage the base fold, rebuild
        // the segment overlay from the still-durable segments (they were never
        // freed — the old directory head is still the committed one), restore the
        // descriptor mirror + slot. Best-effort re-read: a read failure here is
        // recovered by the crash/restart replay (old manifest still anchors the
        // segments), so it degrades rather than corrupts.
        if let Some(condense) = ckpt.condensed.as_ref() {
            let fold = self.fold_lock.write();
            let epoch_guard = FoldEpochGuard {
                epoch: &self.fold_epoch,
            };
            self.array.abort_staged_deltas(&ckpt.staged, free_lsn);
            {
                let mut overlay = self.segment_overlay.lock();
                *overlay = DeltaMap::new();
                for seg in &condense.descriptors {
                    match self.array.read_segment_pages(&seg.data_pids) {
                        Ok(pages) => {
                            for (pid, page) in seg.data_pids.iter().zip(pages.iter()) {
                                match super::delta_run::decode_run_page(page, *pid) {
                                    Ok(decoded) => {
                                        for (pba, pending) in decoded.records {
                                            overlay.merge_pending(pba, pending);
                                        }
                                    }
                                    Err(err) => tracing::warn!(
                                        page_id = *pid,
                                        error = %err,
                                        "condense abort: segment decode failed; overlay rebuild degraded (crash replay recovers)"
                                    ),
                                }
                            }
                        }
                        Err(err) => tracing::warn!(
                            error = %err,
                            "condense abort: segment read failed; overlay rebuild degraded (crash replay recovers)"
                        ),
                    }
                }
                self.segment_overlay_len
                    .store(overlay.len(), Ordering::Release);
            }
            *self.segment_descriptors.lock() = condense.descriptors.clone();
            {
                let mut slot = self.delta_slots[ckpt.restore_slot].lock();
                for &(pba, pending) in &ckpt.drained_deltas {
                    slot.merge_pending(pba, pending);
                }
            }
            drop(epoch_guard);
            drop(fold);
            return;
        }
        // v27 persist checkpoint abort (pre-manifest only — a post-manifest
        // failure retains authority under the sync-poison contract, exactly like
        // the base streaming path). Reverse the overlay publish, pop the
        // descriptor, restore the slot, and free the durable segment data pages.
        if let Some(segment) = ckpt.segment.as_ref() {
            let fold = self.fold_lock.write();
            let epoch_guard = FoldEpochGuard {
                epoch: &self.fold_epoch,
            };
            // Un-publish: subtract the drained deltas (exact net reversal; a
            // stale-high overlay last_lsn is benign — birth_lsn has no live
            // production reader). Prune a PBA this abort drove back to net 0 so
            // the overlay stays clean.
            {
                let mut overlay = self.segment_overlay.lock();
                for &(pba, pending) in &ckpt.drained_deltas {
                    overlay.merge_pending(
                        pba,
                        Pending {
                            delta: -pending.delta,
                            last_lsn: 0,
                        },
                    );
                    if overlay.get(pba).map(|p| p.delta) == Some(0) {
                        overlay.remove(pba);
                    }
                }
                self.segment_overlay_len
                    .store(overlay.len(), Ordering::Release);
            }
            // Pop the descriptor this checkpoint appended (the last one — one
            // checkpoint per flush per shard, aborted before any successor).
            {
                let mut descriptors = self.segment_descriptors.lock();
                if descriptors
                    .last()
                    .is_some_and(|d| d.data_pids == segment.data_pids)
                {
                    descriptors.pop();
                } else {
                    descriptors.retain(|d| d.data_pids != segment.data_pids);
                }
            }
            // Restore the slot so a retry re-appends the segment.
            {
                let mut slot = self.delta_slots[ckpt.restore_slot].lock();
                for &(pba, pending) in &ckpt.drained_deltas {
                    slot.merge_pending(pba, pending);
                }
            }
            drop(epoch_guard);
            drop(fold);
            // Free the durable segment data pages (written pre-fold in step 2).
            self.array.free_segment_pages(&segment.data_pids);
            return;
        }
        if ckpt.is_empty() {
            return;
        }
        let fold = self.fold_lock.write();
        let epoch_guard = FoldEpochGuard {
            epoch: &self.fold_epoch,
        };
        self.array.abort_staged_deltas(&ckpt.staged, free_lsn);
        if ckpt.streaming {
            self.array
                .abort_streamed_fresh_pages(&ckpt.streamed_pages, free_lsn);
        }
        let fresh_page_idxs: Vec<usize> = if ckpt.streaming {
            ckpt.streamed_pages
                .iter()
                .filter(|page| page.revertible())
                .map(|page| page.page_idx)
                .collect()
        } else {
            Vec::new()
        };
        let mut slot = self.delta_slots[ckpt.restore_slot].lock();
        for (pba, pending) in ckpt.drained_deltas {
            if !ckpt.streaming
                || fresh_page_idxs
                    .binary_search(&((pba as usize) / ENTRIES_PER_PAGE))
                    .is_ok()
            {
                slot.merge_pending(pba, pending);
            }
        }
        drop(slot);
        drop(epoch_guard);
        drop(fold);
    }

    /// Synchronous flush for non-checkpoint callers (cold path). Folds
    /// every slot into COW base pages and builds + installs a new page map;
    /// the caller's manifest commit publishes it (then calls
    /// [`Self::published`]).
    pub fn flush(&self) -> Result<()> {
        // v27 (S3) condense-first. A full cold fold (`force=true` all-slot) while
        // un-condensed delta-run segments are anchored would raise base-page
        // generations above the segments' record last_lsns, so a later condense
        // would generation-skip live increfs → rc under-count → premature free
        // (verdict e). So fold every segment into the base FIRST via condense
        // (which drains all slots too), THEN fall through to the all-slot
        // force-fold — which now finds the slots empty and no-ops. Only fire when
        // there are ACTUAL un-condensed segments (descriptors/overlay non-empty) —
        // a reserved-but-empty stable head is non-NULL yet has nothing to fold, so
        // keying on the head pid would spin a directory rewrite every cold flush.
        // Inert when persist is off (no segments). `condense_for_open` KEEPS the
        // STABLE head and empties the directory in place; the caller's manifest
        // commit records that same head (`refresh_manifest_entries` reads
        // `durable_segment_dir_head()`). The now-unreferenced segment pages are
        // deliberately NOT freed here: freeing before the caller's commit is
        // durable would let a crash point the manifest at freed pages. They orphan
        // and are reclaimed by offline verify. Callers: `drop_snapshot`,
        // `drop_volume` / clone, `iter_live_flushed`, open post-replay.
        if self.has_uncondensed_segments() {
            // The folded segments + old directory are still published by the
            // caller's previous manifest; queue them for release once the
            // caller's commit publishes this shard's new root.
            let (retired, _max_lsn) = self.condense_for_open()?;
            self.array.retire_after_publish(retired);
        }
        // Cold path: force-apply (lifecycle-serialized, no in-place retry;
        // folds the snapshot incref whose `last_lsn == created_lsn` equals
        // the array page generation).
        let ckpt = self.begin_checkpoint_all_slots(true)?;
        if ckpt.is_empty() {
            return Ok(());
        }
        // Every page the fold writes is a fresh or private pid and the map is
        // built into fresh pids: until the caller's manifest commit names the
        // new root, the published ledger is untouched. A data-page write error
        // can still be rolled back; past the map build the in-memory authority
        // is retained and the enclosing operation fails closed.
        if let Err(err) = self.array.write_staged_pages(&ckpt.staged) {
            self.abort_checkpoint(ckpt, 0);
            return Err(err);
        }
        let map = match self.build_map() {
            Ok(map) => map,
            Err(err) => {
                drop(ckpt);
                return Err(err);
            }
        };
        if let Some(map) = map {
            if let Err(err) = self
                .array
                .page_store()
                .write_sealed_page_runs(map.sealed().to_vec())
            {
                self.abort_map(map);
                return Err(err);
            }
            self.install_map(map);
        }
        Ok(())
    }

    /// Iterate every live entry. Forces a flush first.
    pub fn iter_live_flushed(&self) -> Result<Vec<(Pba, RcEntry)>> {
        self.flush()?;
        self.array.iter_live()
    }

    /// Iterate every live entry already present in the backing array.
    /// The caller is responsible for checkpointing / draining first.
    pub fn iter_live(&self) -> Result<Vec<(Pba, RcEntry)>> {
        self.array.iter_live()
    }

    /// See [`PagedRefcountArray::for_each_live_parallel`].
    pub(crate) fn for_each_live_parallel(
        &self,
        threads: usize,
        visit: impl Fn(Pba, RcEntry) + Sync,
    ) -> Result<()> {
        self.array.for_each_live_parallel(threads, visit)
    }

    /// See [`PagedRefcountArray::pba_end`].
    pub(crate) fn pba_end(&self) -> Pba {
        self.array.pba_end()
    }

    /// Number of data pages currently on disk for this shard.
    pub fn allocated_data_pages(&self) -> usize {
        self.array.allocated_data_pages()
    }

    /// Every PBA with an in-memory pending delta (any slot) or an
    /// un-condensed delta-run segment contribution — together with
    /// [`Self::iter_live`] the complete set of PBAs whose rc may be non-zero.
    pub(crate) fn pending_pbas(&self) -> Vec<Pba> {
        let mut out: Vec<Pba> = Vec::new();
        for slot in self.delta_slots.iter() {
            out.extend(slot.lock().iter().map(|(pba, _)| *pba));
        }
        out.extend(self.segment_overlay.lock().iter().map(|(pba, _)| *pba));
        out
    }

    /// Best-effort count of in-memory rc deltas awaiting a fold, summed
    /// across all slots. `try_lock` so a slow shard doesn't stall the
    /// diag/watermark path.
    pub fn pending_delta_count(&self) -> usize {
        self.delta_slots
            .iter()
            .map(|s| s.try_lock().map(|d| d.len()).unwrap_or(0))
            .sum()
    }
}

#[cfg(test)]
mod tests;
