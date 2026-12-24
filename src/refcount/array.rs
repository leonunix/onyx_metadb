//! Disk-backed paged refcount array.
//!
//! Layout: PBA space partitioned into fixed-size pages. Each *data*
//! page holds [`ENTRIES_PER_PAGE`] consecutive `(rc, birth_lsn)` pairs
//! starting at `pba = page_idx * ENTRIES_PER_PAGE`. Each shard owns
//! one *meta* page that records the data page id for every page_idx
//! the shard has ever populated. Holes (PBA ranges with rc=0
//! everywhere) are encoded as `PageId(0)` in the meta page and
//! consume neither a data page on disk nor an entry in the page
//! cache.
//!
//! # On-disk encoding
//!
//! ## Data page (PageType::RefcountArray)
//! - shared header (64 B) — `generation` doubles as `last_applied_lsn`
//!   so replay can skip ops whose LSN ≤ page generation. (Refcount
//!   apply is NOT idempotent — see metadb/CLAUDE.md recovery section.)
//! - payload (4032 B):
//!   for slot in 0..ENTRIES_PER_PAGE (336):
//!     rc[slot]:        u32 LE  (offset slot*12)
//!     birth_lsn[slot]: u64 LE  (offset slot*12 + 4)
//!   336 × 12 = 4032 B (no slack)
//!
//! ## Page table
//! The `page_idx -> PageId` table is a COW [`crate::page_map::PageMap`] whose
//! root is the shard's entry in `manifest.refcount_shard_roots`. Databases
//! written before the page map carry a linked meta chain instead
//! ([`crate::paged_meta`], `PageType::RefcountArray` with
//! `key_count = META_KEY_COUNT_MARKER`); it is read at open and superseded
//! by the first map build.
//!
//! # Crash model: COW, published with the manifest
//!
//! A fold never rewrites a data page the published manifest can reach: a
//! page staged for the first time since its map was built gets a FRESH pid
//! (`page_table[idx]` swings to it; the old pid is superseded), and only a
//! pid allocated since the last map build — still unreachable from any
//! published root — is rewritten in place. [`PagedRefcountArray::build_map`]
//! writes the changed map nodes into fresh pids too. The caller writes every
//! fresh page, records the new root in the manifest, and after the manifest
//! is durable calls [`PagedRefcountArray::published`], which releases the
//! pids that root no longer references. A crash anywhere recovers the ledger
//! exactly as the last published manifest names it, in step with the L2P and
//! dedup state of the same checkpoint.
//!
//! # Concurrency
//!
//! Disk I/O is gated by a single shard-level `Mutex`; readers contend
//! with the apply lane on it. Refcount reads are infrequent vs L2P
//! reads, so the mutex coarsen does not show up in metrics.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;

use super::RcEntry;
use crate::cache::PageCache;
use crate::error::{MetaDbError, Result};
use crate::page::{PAGE_PAYLOAD_SIZE, Page, PageHeader, PageType};
use crate::page_map::{PageMap, PageMapCheckpoint, PageMapKind};
use crate::page_store::{IoLaneClass, PageStore};
use crate::paged_meta;
use crate::types::{Lsn, NULL_PAGE, PageId, Pba};

use super::delta::Pending;

/// Entries per data page. 336 × 12 B = 4032 B = PAGE_PAYLOAD_SIZE.
pub const ENTRIES_PER_PAGE: usize = 336;
pub(crate) const ENTRY_BYTES: usize = 12;

/// Marker stored in the shared header's `key_count` slot to distinguish
/// the meta page from data pages of the same `PageType`. Data pages
/// have `key_count = 0` (we don't track liveness per-slot since the
/// `rc == 0` check already disambiguates).
const META_KEY_COUNT_MARKER: u16 = 0xFFFF;
const DATA_KEY_COUNT_MARKER: u16 = 0;

// A checkpoint can touch millions of sparse refcount pages. Keep the base-page
// read parallelism bounded so the returned Arc<Page>s cannot pin an entire
// checkpoint above the configured cache capacity while sealed pages accumulate.
pub(super) const STAGE_BASE_READ_BATCH_PAGES: usize = 4096;

const _: () = {
    assert!(ENTRIES_PER_PAGE * ENTRY_BYTES == PAGE_PAYLOAD_SIZE);
};

pub struct PagedRefcountArray {
    page_store: Arc<PageStore>,
    page_cache: Arc<PageCache>,
    inner: Mutex<Inner>,
    allocated_data_pages: AtomicUsize,
}

/// One sealed data page produced by a sample-phase stage. Tracks whether
/// the page id was freshly allocated for a hole (`is_fresh`) or COW'd off a
/// published page (`replaced` = the superseded pid, else 0), so abort can
/// put the old mapping back.
pub struct StagedPage {
    pub page_id: PageId,
    pub page_idx: usize,
    pub sealed: Arc<Page>,
    pub is_fresh: bool,
    pub replaced: PageId,
}

/// Compact checkpoint bookkeeping retained after a streaming data-page write
/// has completed. Unlike [`StagedPage`], this carries no page payload Arc.
#[derive(Clone, Copy, Debug)]
pub(super) struct StagedPageMeta {
    pub page_id: PageId,
    pub page_idx: usize,
    pub is_fresh: bool,
    pub replaced: PageId,
}

impl StagedPageMeta {
    /// Whether abort can restore this page's pre-fold mapping (a fresh hole
    /// or a COW copy); an in-place rewrite of a private pid cannot.
    pub(super) fn revertible(&self) -> bool {
        self.is_fresh || self.replaced != 0
    }
}

/// A built page-map checkpoint awaiting its write ([`PagedRefcountArray::install_map`]).
pub struct RcMapCheckpoint {
    map: PageMapCheckpoint,
    dirty_len: usize,
}

impl RcMapCheckpoint {
    pub(crate) fn root(&self) -> PageId {
        self.map.root()
    }

    pub(crate) fn sealed(&self) -> &[(PageId, Arc<Page>)] {
        &self.map.sealed
    }
}

/// A built-and-written map not yet confirmed published: the pids it stops
/// referencing are released once a manifest naming `root` is durable.
struct PendingPublish {
    root: PageId,
    superseded: Vec<PageId>,
}

/// The full set of sealed pages from one shard's sample-phase work,
/// plus the highest LSN merged into them. Returned by
/// [`PagedRefcountArray::stage_deltas_in_memory`].
pub struct StagedDeltas {
    pub pages: Vec<StagedPage>,
    /// Highest LSN observed across the staged pages' headers. Equal
    /// to `max(pending.last_lsn)` over the drained delta batch when
    /// the on-disk page generations were lower; otherwise equal to
    /// the prior page generation. Used by tests / metrics; the page
    /// header generation is the durable record.
    pub max_lsn: Lsn,
}

impl StagedDeltas {
    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    /// Append `(page_id, sealed)` pairs to a shared write-out vec —
    /// matches L2P's `FlushedSnapshot::append_sealed_pages` pattern so
    /// refcount sealed pages share a single
    /// `page_store.write_sealed_page_runs` + `sync` with L2P during
    /// `flush_with_gate`.
    pub fn append_sealed_pages(&self, out: &mut Vec<(PageId, Arc<Page>)>) {
        out.extend(
            self.pages
                .iter()
                .map(|page| (page.page_id, page.sealed.clone())),
        );
    }

    pub(super) fn compact_pages(&self) -> Vec<StagedPageMeta> {
        self.pages
            .iter()
            .map(|page| StagedPageMeta {
                page_id: page.page_id,
                page_idx: page.page_idx,
                is_fresh: page.is_fresh,
                replaced: page.replaced,
            })
            .collect()
    }
}

struct Inner {
    /// Mirrors the in-memory page table. Length is the highest
    /// page_idx ever written + 1; interior holes hold `PageId(0)`.
    page_table: Vec<PageId>,
    /// Layout of `page_table` as last built ([`PagedRefcountArray::build_map`]).
    map: PageMap,
    /// Legacy linked meta chain this shard was opened from; superseded by
    /// the first map build.
    legacy_chain: Vec<PageId>,
    /// `page_idx` whose pid changed since `map` was built.
    dirty: Vec<usize>,
    /// Data pids allocated since the last map build: unreachable from any
    /// built (let alone published) map, so a later fold in the same window
    /// may rewrite them in place.
    private: HashSet<PageId>,
    /// Pids replaced since the last map build. Still reachable from the
    /// published state; they move to the next built map's release list.
    superseded: Vec<PageId>,
    /// Built maps awaiting publication, oldest first.
    pending_publish: Vec<PendingPublish>,
    /// Dirty-staged page overlay: pid -> sealed (or placeholder) page
    /// content for every staged-but-not-yet-durable data page. The rc
    /// analogue of the paged tree's `PageBuf` dirty set.
    ///
    /// Why it must exist: the checkpoint fold (`stage_one_page`) runs in
    /// the GATELESS sample phase (BFG gate-shrink), so
    /// commit-side reads (`RcShard::stage` / `lookup_entry` under
    /// `rc_authoritative_reclaim`) are concurrent with it. The staged
    /// page only enters the *evictable* shared LRU; its disk write is
    /// the flush's later `write_sealed_page_runs` batch. If the LRU
    /// evicts the staged page inside that window, a reader falls
    /// through to disk and sees, for a fresh page, unwritten zeros
    /// (`PageMagicMismatch 0x0` — the 2026-06-11 nvme-box commit-error
    /// case), or, for a pre-existing page, the PRE-fold content while the
    /// delta slot was already cleared (silent rc under-count → spurious
    /// `freed_pba` → premature free). Every data-page read therefore
    /// consults this overlay (under `inner`) before the cache/disk.
    ///
    /// Entries are inserted under the SAME `inner` lock that publishes
    /// the pid in `page_table` (fresh pages get an all-zero placeholder
    /// at publish time, replaced by the sealed page once built), and
    /// removed by `clear_staged` once the page bytes are durable, or by
    /// `abort_staged_deltas` (always BEFORE the fresh pid is freed, so a
    /// recycled pid can never be shadowed by a stale overlay entry).
    staged_overlay: HashMap<PageId, Arc<Page>>,
}

struct CleanPageRun {
    page_id: PageId,
    start: usize,
    end: usize,
}

#[derive(Clone)]
struct StagePageBase {
    page_idx: usize,
    page_id: PageId,
    is_fresh: bool,
    /// Superseded pid when this base is a COW copy, else 0.
    replaced: PageId,
    base: Option<Arc<Page>>,
}

impl PagedRefcountArray {
    /// Create a fresh shard backing store and write its (empty) page map.
    /// The returned `meta_page_id()` must be recorded in the manifest.
    pub fn create(page_store: Arc<PageStore>, page_cache: Arc<PageCache>) -> Result<Self> {
        let me = Self::with_inner(
            page_store,
            page_cache,
            Vec::new(),
            PageMap::empty(PageMapKind::Refcount),
            Vec::new(),
        );
        // Fresh pids: nothing published references this shard yet.
        me.write_map_now()?;
        Ok(me)
    }

    fn with_inner(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        page_table: Vec<PageId>,
        map: PageMap,
        legacy_chain: Vec<PageId>,
    ) -> Self {
        let allocated_data_pages = page_table.iter().filter(|&&pid| pid != 0).count();
        Self {
            page_store,
            page_cache,
            inner: Mutex::new(Inner {
                page_table,
                map,
                legacy_chain,
                dirty: Vec::new(),
                private: HashSet::new(),
                superseded: Vec::new(),
                pending_publish: Vec::new(),
                staged_overlay: HashMap::new(),
            }),
            allocated_data_pages: AtomicUsize::new(allocated_data_pages),
        }
    }

    /// Open an existing shard at its manifest root: a page-map root, or the
    /// head of a legacy linked meta chain.
    pub fn open(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        meta_page_id: PageId,
    ) -> Result<Self> {
        let head = page_store.read_page(meta_page_id)?;
        if PageMap::is_root_page(&head)? {
            let (map, table, _) = PageMap::open(&page_store, meta_page_id, PageMapKind::Refcount)?;
            return Ok(Self::with_inner(page_store, page_cache, table, map, Vec::new()));
        }
        let read = paged_meta::read_chain(
            &page_store,
            meta_page_id,
            PageType::RefcountArray,
            META_KEY_COUNT_MARKER,
            0,
        )?;
        Ok(Self::with_inner(
            page_store,
            page_cache,
            read.page_table,
            PageMap::empty(PageMapKind::Refcount),
            read.chain_pids,
        ))
    }

    /// Root of the shard's in-memory page map — the value the next manifest
    /// commit records (the legacy chain head before the first map build).
    pub fn meta_page_id(&self) -> PageId {
        let inner = self.inner.lock();
        if inner.map.root() != NULL_PAGE {
            inner.map.root()
        } else {
            inner.legacy_chain.first().copied().unwrap_or(NULL_PAGE)
        }
    }

    /// Build the page-map checkpoint for every table change since the last
    /// build (a full map for a fresh or legacy-chain shard). `None` when the
    /// map is unchanged. Nothing is installed: the caller writes
    /// [`RcMapCheckpoint::sealed`], then [`Self::install_map`]s it.
    pub fn build_map(&self) -> Result<Option<RcMapCheckpoint>> {
        let (map, table, dirty) = {
            let inner = self.inner.lock();
            if inner.dirty.is_empty() && inner.map.root() != NULL_PAGE {
                return Ok(None);
            }
            (inner.map.clone(), inner.page_table.clone(), inner.dirty.clone())
        };
        let dirty_len = dirty.len();
        let map = map.checkpoint(&self.page_store, &[], &table, &dirty, 0)?;
        Ok(Some(RcMapCheckpoint { map, dirty_len }))
    }

    /// Install a map checkpoint whose pages are written. From here
    /// [`Self::meta_page_id`] names it; the pids it stops referencing are
    /// released by [`Self::published`] once a manifest naming it is durable.
    pub fn install_map(&self, ckpt: RcMapCheckpoint) {
        let RcMapCheckpoint { map, dirty_len } = ckpt;
        let mut inner = self.inner.lock();
        let root = map.root();
        let mut superseded = std::mem::take(&mut inner.superseded);
        superseded.extend(map.superseded.iter().copied());
        superseded.append(&mut inner.legacy_chain);
        inner.pending_publish.push(PendingPublish { root, superseded });
        inner.map = map.into_next();
        let dirty_len = dirty_len.min(inner.dirty.len());
        inner.dirty.drain(..dirty_len);
        inner.private.clear();
    }

    /// Discard a built map checkpoint that will not be installed.
    pub fn abort_map(&self, ckpt: RcMapCheckpoint) {
        let pids = ckpt.map.fresh_pids();
        if let Err(err) = self.page_store.free_many(&pids, 0) {
            tracing::warn!(
                pages = pids.len(),
                error = %err,
                "abort_map: failed to free unwritten page-map pids"
            );
        }
    }

    /// A manifest naming `root` is durable: return every pid no root at or
    /// after it references, for the caller to free. A root that is not a
    /// pending built map (e.g. a commit carrying an older root forward) is a
    /// no-op.
    pub fn published(&self, root: PageId) -> Vec<PageId> {
        let mut inner = self.inner.lock();
        let Some(pos) = inner.pending_publish.iter().rposition(|p| p.root == root) else {
            return Vec::new();
        };
        inner
            .pending_publish
            .drain(..=pos)
            .flat_map(|p| p.superseded)
            .collect()
    }

    /// What [`Self::published`]`(root)` will release, without releasing it.
    pub fn pending_superseded(&self, root: PageId) -> Vec<PageId> {
        let inner = self.inner.lock();
        let Some(pos) = inner.pending_publish.iter().rposition(|p| p.root == root) else {
            return Vec::new();
        };
        inner.pending_publish[..=pos]
            .iter()
            .flat_map(|p| p.superseded.iter().copied())
            .collect()
    }

    /// Free pids returned by [`Self::published`], invalidating their cache
    /// entries first so a stale page can never be read after reuse.
    pub(super) fn free_released(&self, pids: &[PageId], generation: Lsn) {
        for &pid in pids {
            self.page_cache.invalidate(pid);
        }
        if !pids.is_empty()
            && let Err(err) = self.page_store.free_many(pids, generation)
        {
            tracing::warn!(
                pages = pids.len(),
                error = %err,
                "refcount array: failed to free superseded pages (leak only)"
            );
        }
    }

    /// Queue pids the in-memory state stopped referencing outside a fold (e.g.
    /// condensed segment pages) for release with the next published map.
    pub(super) fn retire_after_publish(&self, pids: Vec<PageId>) {
        self.inner.lock().superseded.extend(pids);
    }

    /// Build + write + install the map right now (fresh shard / tests).
    fn write_map_now(&self) -> Result<()> {
        if let Some(ckpt) = self.build_map()? {
            if let Err(err) = self.page_store.write_sealed_page_runs(ckpt.sealed().to_vec()) {
                self.abort_map(ckpt);
                return Err(err);
            }
            self.install_map(ckpt);
        }
        Ok(())
    }

    /// Populate the shared cache with every allocated refcount data page.
    /// The page table itself is already resident in `inner` after open.
    pub(crate) fn warmup_data_pages(&self) -> Result<u64> {
        const READ_BATCH_PAGES: usize = 4096;
        let page_ids: Vec<PageId> = self
            .inner
            .lock()
            .page_table
            .iter()
            .copied()
            .filter(|pid| *pid != 0)
            .collect();
        for chunk in page_ids.chunks(READ_BATCH_PAGES) {
            self.page_cache.get_many(chunk)?;
        }
        Ok(page_ids.len() as u64)
    }

    /// Resolve `page_idx` to its pid and, if the page is currently
    /// staged (dirty, not yet durable), the overlay copy — both under
    /// ONE `inner` acquisition so a reader can never observe a
    /// published pid without its overlay entry. Returns `(0, None)`
    /// for a hole.
    fn resolve_data_page(&self, page_idx: usize) -> (PageId, Option<Arc<Page>>) {
        let inner = self.inner.lock();
        let pid = inner.page_table.get(page_idx).copied().unwrap_or(0);
        if pid == 0 {
            return (0, None);
        }
        let staged = inner.staged_overlay.get(&pid).cloned();
        if staged.is_some() {
            super::note_staged_overlay_hit();
        }
        (pid, staged)
    }

    /// Look up one entry. Returns [`RcEntry::ZERO`] if no data page
    /// is allocated for the PBA's page_idx.
    pub fn get(&self, pba: Pba) -> Result<RcEntry> {
        self.get_with_page_lsn(pba).map(|(entry, _)| entry)
    }

    /// Look up one entry and the generation of the exact backing page used
    /// for that entry. Sampling both from one resolved page is required by
    /// commit-side staging: a separate `get` + `page_lsn` could straddle a
    /// checkpoint publish and make replay-skip decisions from a torn view.
    pub(crate) fn get_with_page_lsn(&self, pba: Pba) -> Result<(RcEntry, Lsn)> {
        let (page_idx, slot) = page_offset(pba);
        let (page_id, staged) = self.resolve_data_page(page_idx);
        if page_id == 0 {
            return Ok((RcEntry::ZERO, 0));
        }
        let page = match staged {
            Some(page) => page,
            None => self.page_cache.get(page_id)?,
        };
        Ok((read_entry(&page, slot), page.header()?.generation))
    }

    /// Resolve a batch of entries and their backing-page generations with one
    /// page-table lock and one cache multi-get. The page generation is the
    /// replay-skip operand used by [`crate::refcount::RcShard::stage_batch`].
    pub(crate) fn get_many_with_page_lsn(&self, pbas: &[Pba]) -> Result<Vec<(RcEntry, Lsn)>> {
        if pbas.is_empty() {
            return Ok(Vec::new());
        }
        if pbas.is_sorted() {
            return self.get_many_sorted_with_page_lsn(pbas);
        }

        let resolved: Vec<(PageId, Option<Arc<Page>>, usize)> = {
            let inner = self.inner.lock();
            pbas.iter()
                .map(|&pba| {
                    let (page_idx, slot) = page_offset(pba);
                    let pid = inner.page_table.get(page_idx).copied().unwrap_or(0);
                    let staged = if pid == 0 {
                        None
                    } else {
                        inner.staged_overlay.get(&pid).cloned()
                    };
                    if staged.is_some() {
                        super::note_staged_overlay_hit();
                    }
                    (pid, staged, slot)
                })
                .collect()
        };

        let disk_pids: Vec<PageId> = resolved
            .iter()
            .filter_map(|(pid, staged, _)| (*pid != 0 && staged.is_none()).then_some(*pid))
            .collect();
        let disk_pages = self.page_cache.get_many(&disk_pids)?;
        let mut disk_pages = disk_pages.into_iter();
        let mut out = Vec::with_capacity(pbas.len());
        for (pid, staged, slot) in resolved {
            if pid == 0 {
                out.push((RcEntry::ZERO, 0));
                continue;
            }
            let page = match staged {
                Some(page) => page,
                None => disk_pages.next().ok_or_else(|| {
                    crate::error::MetaDbError::Corruption(
                        "refcount batch page iterator underflow".into(),
                    )
                })?,
            };
            out.push((read_entry(&page, slot), page.header()?.generation));
        }
        debug_assert!(disk_pages.next().is_none());
        Ok(out)
    }

    /// Sorted hot path used by commit-side refcount staging. Resolve each
    /// logical refcount page once, borrow cache hits in place, and decode all
    /// covered PBA slots without expanding one `Arc<Page>` per PBA.
    pub(crate) fn get_many_sorted_with_page_lsn(
        &self,
        pbas: &[Pba],
    ) -> Result<Vec<(RcEntry, Lsn)>> {
        if pbas.is_empty() {
            return Ok(Vec::new());
        }
        debug_assert!(
            pbas.is_sorted(),
            "sorted refcount lookup requires nondecreasing PBAs"
        );

        let mut out = vec![(RcEntry::ZERO, 0); pbas.len()];
        let mut clean_runs = Vec::new();
        {
            let inner = self.inner.lock();
            let overlay_empty = inner.staged_overlay.is_empty();
            let mut start = 0;
            while start < pbas.len() {
                let (page_idx, _) = page_offset(pbas[start]);
                let mut end = start + 1;
                while end < pbas.len() && page_offset(pbas[end]).0 == page_idx {
                    end += 1;
                }

                let page_id = inner.page_table.get(page_idx).copied().unwrap_or(0);
                if page_id == 0 {
                    start = end;
                    continue;
                }
                if !overlay_empty && let Some(page) = inner.staged_overlay.get(&page_id) {
                    decode_page_run(page, pbas, start, end, &mut out)?;
                    for _ in start..end {
                        super::note_staged_overlay_hit();
                    }
                } else {
                    clean_runs.push(CleanPageRun {
                        page_id,
                        start,
                        end,
                    });
                }
                start = end;
            }
        }

        let requests: Vec<(PageId, usize)> = clean_runs
            .iter()
            .map(|run| (run.page_id, run.end - run.start))
            .collect();
        self.page_cache
            .visit_many_weighted(&requests, |request_idx, page| {
                let run = &clean_runs[request_idx];
                decode_page_run(page, pbas, run.start, run.end, &mut out)
            })?;
        Ok(out)
    }

    /// `last_applied_lsn` recorded on the data page covering `pba`.
    /// Returns 0 if no page is allocated yet (replay must apply
    /// unconditionally for a fresh page).
    pub fn page_lsn(&self, pba: Pba) -> Result<Lsn> {
        let (page_idx, _) = page_offset(pba);
        let (page_id, staged) = self.resolve_data_page(page_idx);
        if page_id == 0 {
            return Ok(0);
        }
        let page = match staged {
            Some(page) => page,
            None => self.page_cache.get(page_id)?,
        };
        Ok(page.header()?.generation)
    }

    /// Apply a batch of pending deltas to the on-disk array. Groups
    /// by data page so each page is read+written exactly once. Marks
    /// the meta page dirty if any new data pages were allocated.
    /// The caller must subsequently build + write the page map
    /// ([`Self::build_map`]) and publish it.
    /// the meta page.
    ///
    /// Implemented as `stage_deltas_in_memory` followed by
    /// `write_staged_pages`. Cold callers (`RcShard::flush` wrapper,
    /// non-checkpoint paths) use this; the checkpoint hot path drives
    /// the two halves separately so the disk write happens outside
    /// `apply_gate.write()`.
    pub fn apply_deltas(&self, deltas: Vec<(Pba, Pending)>) -> Result<()> {
        let staged = self.stage_deltas_in_memory(deltas, false)?;
        self.write_staged_pages(&staged)
    }

    /// Sample-phase work for the checkpoint snapshot model: drain
    /// in-memory state only, no disk IO. Builds sealed pages from the
    /// drained delta batch, allocates fresh page ids for previously-hole
    /// `page_idx` slots, extends `inner.page_table` to point at them,
    /// and inserts each sealed page into the shared `page_cache` so
    /// subsequent `RcShard::stage` reads observe the staged content.
    /// Returns a [`StagedDeltas`] the caller can later persist via
    /// [`Self::write_staged_pages`] (or hand to the global flush
    /// `sealed_pages` runner) and roll back via
    /// [`Self::abort_staged_deltas`].
    ///
    /// `force = true` (the cold-path lifecycle fold,
    /// [`crate::refcount::RcShard::flush`]) folds every drained delta even
    /// when `page_generation >= last_lsn` would normally skip it: the
    /// per-fold replay-skip exists for in-place checkpoint *retries*, but
    /// the cold path is driven by serialized lifecycle ops that never
    /// retry in place, and the non-WAL snapshot incref legitimately
    /// carries `last_lsn == created_lsn ==` the array page's current
    /// generation (the last pre-snapshot op), so it MUST apply despite the
    /// `>=`. The hot run_sync_cycle fold passes `false`. See
    /// [`stage_one_page`].
    pub fn stage_deltas_in_memory(
        &self,
        mut deltas: Vec<(Pba, Pending)>,
        force: bool,
    ) -> Result<StagedDeltas> {
        self.stage_deltas_in_memory_preserving(&mut deltas, force, &[])
    }

    /// Like [`Self::stage_deltas_in_memory`] but additionally applies a set
    /// of **force-increfs** — an unconditional `+1` to each `force_increfs`
    /// pba that (a) always applies (never gated by the per-page replay-skip)
    /// and (b) contributes nothing to the page generation. This is how a
    /// snapshot-root incref folds inside the BFG sync cycle: it must land even
    /// when its natural lsn `<=` the page generation (the snapshot-take group
    /// often has no commits of its own), and it must not
    /// raise the generation — bumping it to a value above a future COW
    /// delta on a SIBLING pid sharing the data page would mis-skip that
    /// sibling's fold → child premature-free (the "bone"). A force-incref
    /// is +1 only, so it never underflows; its idempotency across the
    /// cycle's abort-retry rides the same publish/clear + abort_staged
    /// machinery as the normal slot deltas (the caller recomputes the
    /// incref set from the queued snapshot task each cycle attempt).
    pub fn stage_deltas_in_memory_with_force_increfs(
        &self,
        mut deltas: Vec<(Pba, Pending)>,
        force: bool,
        force_increfs: &[Pba],
    ) -> Result<StagedDeltas> {
        self.stage_deltas_in_memory_preserving(&mut deltas, force, force_increfs)
    }

    /// Stage a fold while retaining the caller's delta vector for checkpoint
    /// rollback. Sorting the slice in place groups logical data pages without
    /// cloning the full delta set or allocating one small `Vec` per page.
    pub(crate) fn stage_deltas_in_memory_preserving(
        &self,
        deltas: &mut [(Pba, Pending)],
        force: bool,
        force_increfs: &[Pba],
    ) -> Result<StagedDeltas> {
        let staged = self.build_staged_deltas(deltas, force, force_increfs)?;
        self.publish_staged_deltas(&staged);
        self.seed_staged_deltas(&staged);
        Ok(staged)
    }

    /// The fold's expensive half — resolve every base page, apply the deltas,
    /// seal — without changing any value a reader can observe: holes get zero
    /// placeholders and COW slots swing to a fresh pid carrying the unchanged
    /// base, both under `inner`. The new contents become visible only through
    /// [`Self::publish_staged_deltas`]. Valid only while no other fold of this
    /// array runs (the shard's `fold_build` mutex): the built pages are a
    /// function of the bases read here. Undo with [`Self::abort_staged_deltas`].
    pub(crate) fn build_staged_deltas(
        &self,
        deltas: &mut [(Pba, Pending)],
        force: bool,
        force_increfs: &[Pba],
    ) -> Result<StagedDeltas> {
        if deltas.is_empty() && force_increfs.is_empty() {
            return Ok(StagedDeltas {
                pages: Vec::new(),
                max_lsn: 0,
            });
        }

        // Stable ordering preserves the former slot-by-slot insertion order
        // when the all-slot recovery path contributes the same PBA more than
        // once. Production's one-slot fold has distinct PBAs.
        deltas.sort_by_key(|(pba, _)| page_offset(*pba).0);

        // Force-increfs grouped by data page. A page may appear in both maps
        // (a snapshot root that also took a COW delta this cycle) or only
        // here (an unmodified shared root) — the union is walked below.
        let mut force_by_page: HashMap<usize, Vec<usize>> = HashMap::new();
        for &pba in force_increfs {
            let (page_idx, slot) = page_offset(pba);
            force_by_page.entry(page_idx).or_default().push(slot);
        }

        let mut max_lsn: Lsn = 0;
        let mut page_idxs = Vec::new();
        let mut cursor = 0;
        while cursor < deltas.len() {
            let page_idx = page_offset(deltas[cursor].0).0;
            page_idxs.push(page_idx);
            cursor += 1;
            while cursor < deltas.len() && page_offset(deltas[cursor].0).0 == page_idx {
                cursor += 1;
            }
        }
        page_idxs.extend(force_by_page.keys().copied());
        page_idxs.sort_unstable();
        page_idxs.dedup();

        let mut pages = Vec::with_capacity(page_idxs.len());
        let mut delta_cursor = 0;
        for page_idx_batch in page_idxs.chunks(STAGE_BASE_READ_BATCH_PAGES) {
            // Consume each bounded base batch before fetching the next one.
            // The staged output remains live for checkpoint writeout, but the
            // replaced clean bases become evictable as this Vec is dropped.
            let page_bases = match self.resolve_stage_page_bases(page_idx_batch) {
                Ok(page_bases) => page_bases,
                Err(err) => {
                    self.abort_staged_deltas(&StagedDeltas { pages, max_lsn }, 0);
                    return Err(err);
                }
            };
            let mut page_bases = page_bases.into_iter().peekable();
            while let Some(page_base) = page_bases.next() {
                let failed_base = page_base.is_fresh.then(|| page_base.clone());
                let delta_start = delta_cursor;
                while delta_cursor < deltas.len()
                    && page_offset(deltas[delta_cursor].0).0 == page_base.page_idx
                {
                    delta_cursor += 1;
                }
                let force_slots = force_by_page
                    .remove(&page_base.page_idx)
                    .unwrap_or_default();
                let staged = match self.stage_one_page(
                    page_base,
                    &deltas[delta_start..delta_cursor],
                    force,
                    &force_slots,
                ) {
                    Ok(staged) => staged,
                    Err(err) => {
                        self.abort_unstaged_page_bases(failed_base);
                        self.abort_unstaged_page_bases(page_bases);
                        self.abort_staged_deltas(&StagedDeltas { pages, max_lsn }, 0);
                        return Err(err);
                    }
                };
                let page_gen = match staged.sealed.header() {
                    Ok(header) => header.generation,
                    Err(err) => {
                        pages.push(staged);
                        self.abort_unstaged_page_bases(page_bases);
                        self.abort_staged_deltas(&StagedDeltas { pages, max_lsn }, 0);
                        return Err(err);
                    }
                };
                if page_gen > max_lsn {
                    max_lsn = page_gen;
                }
                pages.push(staged);
            }
        }
        debug_assert_eq!(delta_cursor, deltas.len());
        Ok(StagedDeltas { pages, max_lsn })
    }

    /// Make built pages the array's content: concurrent `RcShard::stage` /
    /// `lookup_entry` reads observe the post-stage entries from here on
    /// (replay-skip correctness), and the overlay — unlike the LRU — cannot be
    /// evicted before the page bytes are durable. `clear_staged` drops the
    /// entries once `write_sealed_page_runs` + sync have landed. One `inner`
    /// acquisition for the whole fold.
    pub(crate) fn publish_staged_deltas(&self, staged: &StagedDeltas) {
        let mut inner = self.inner.lock();
        for page in &staged.pages {
            inner.staged_overlay.insert(page.page_id, page.sealed.clone());
        }
    }

    /// Seed the shared LRU with published pages so post-clear reads hit cache
    /// instead of re-reading the just-written page from disk. Readers consult
    /// the overlay first, so this may run after the fold lock is released.
    pub(crate) fn seed_staged_deltas(&self, staged: &StagedDeltas) {
        for page in &staged.pages {
            self.page_cache
                .replace_or_insert(page.page_id, page.sealed.clone());
        }
    }

    /// Resolve every page touched by one refcount fold before applying deltas.
    /// Existing clean pages are fetched through one cache multi-get, so cold
    /// checkpoint work reaches the page device as a queued batch instead of a
    /// serial `read_page` loop. Fresh and staged-overlay pages retain the same
    /// publish-before-clear visibility guarantees as the former per-page path.
    fn resolve_stage_page_bases(&self, page_idxs: &[usize]) -> Result<Vec<StagePageBase>> {
        let mut page_bases = Vec::with_capacity(page_idxs.len());
        let mut clean_positions = Vec::new();
        {
            let mut inner = self.inner.lock();
            for &page_idx in page_idxs {
                if page_idx >= inner.page_table.len() {
                    inner.page_table.resize(page_idx + 1, 0);
                }
                if inner.page_table[page_idx] == 0 {
                    let page_id = match self.page_store.allocate() {
                        Ok(page_id) => page_id,
                        Err(err) => {
                            drop(inner);
                            self.abort_unstaged_page_bases(page_bases);
                            return Err(err);
                        }
                    };
                    inner.page_table[page_idx] = page_id;
                    inner.dirty.push(page_idx);
                    inner.private.insert(page_id);
                    self.allocated_data_pages.fetch_add(1, Ordering::Relaxed);

                    // Publish a valid zero base atomically with the new pid.
                    // Concurrent readers must never fall through to the fresh
                    // page's unwritten disk backing while this fold is built.
                    let mut placeholder = new_empty_data_page();
                    placeholder.seal();
                    inner.staged_overlay.insert(page_id, Arc::new(placeholder));
                    page_bases.push(StagePageBase {
                        page_idx,
                        page_id,
                        is_fresh: true,
                        replaced: 0,
                        base: None,
                    });
                    continue;
                }

                let page_id = inner.page_table[page_idx];
                let base = inner.staged_overlay.get(&page_id).cloned();
                let position = page_bases.len();
                if inner.private.contains(&page_id) {
                    // Not yet in any built map: rewrite in place.
                    page_bases.push(StagePageBase {
                        page_idx,
                        page_id,
                        is_fresh: false,
                        replaced: 0,
                        base,
                    });
                } else {
                    // Reachable from a built / published map: COW into a
                    // fresh pid. The swing happens with the base read below
                    // (`base == None` until then), and the published pid stays
                    // intact until the root that drops it is durable.
                    let fresh = match self.page_store.allocate() {
                        Ok(fresh) => fresh,
                        Err(err) => {
                            drop(inner);
                            self.abort_unstaged_page_bases(page_bases);
                            return Err(err);
                        }
                    };
                    inner.private.insert(fresh);
                    page_bases.push(StagePageBase {
                        page_idx,
                        page_id: fresh,
                        is_fresh: false,
                        replaced: page_id,
                        base,
                    });
                }
                if page_bases[position].base.is_none() {
                    clean_positions.push(position);
                }
            }
        }

        // A COW base reads the REPLACED (published) page.
        let clean_page_ids: Vec<PageId> = clean_positions
            .iter()
            .map(|&position| match page_bases[position].replaced {
                0 => page_bases[position].page_id,
                replaced => replaced,
            })
            .collect();
        let clean_pages = match self.page_cache.get_many(&clean_page_ids) {
            Ok(clean_pages) => clean_pages,
            Err(err) => {
                self.abort_unstaged_page_bases(page_bases);
                return Err(err);
            }
        };
        debug_assert_eq!(clean_pages.len(), clean_positions.len());
        for (position, page) in clean_positions.into_iter().zip(clean_pages) {
            page_bases[position].base = Some(page);
        }
        // Swing every COW slot to its fresh pid, publishing the (unchanged)
        // base under the fresh pid in the same `inner` critical section so a
        // reader resolving the new pid never falls through to its unwritten
        // disk backing.
        {
            let mut inner = self.inner.lock();
            for page_base in &page_bases {
                if page_base.replaced == 0 {
                    continue;
                }
                let base = page_base
                    .base
                    .clone()
                    .expect("COW base resolved above");
                inner.staged_overlay.insert(page_base.page_id, base);
                inner.page_table[page_base.page_idx] = page_base.page_id;
                inner.dirty.push(page_base.page_idx);
                inner.superseded.push(page_base.replaced);
            }
        }
        Ok(page_bases)
    }

    /// Undo fresh page reservations that were published with zero placeholders
    /// but never reached [`Self::stage_one_page`]. Existing-page bases have no
    /// state to undo and are simply dropped.
    fn abort_unstaged_page_bases(&self, page_bases: impl IntoIterator<Item = StagePageBase>) {
        for page_base in page_bases {
            if !page_base.is_fresh && page_base.replaced == 0 {
                continue;
            }
            self.revert_fresh_pid(page_base.page_idx, page_base.page_id, page_base.replaced);
        }
    }

    /// Undo one fresh-hole or COW allocation that never became durable:
    /// point `page_idx` back at its previous pid (0 for a hole), forget the
    /// fresh pid, and free it. The previous page is intact (never written).
    fn revert_fresh_pid(&self, page_idx: usize, page_id: PageId, replaced: PageId) {
        {
            let mut inner = self.inner.lock();
            if page_idx < inner.page_table.len() && inner.page_table[page_idx] == page_id {
                inner.page_table[page_idx] = replaced;
                if replaced == 0 {
                    self.allocated_data_pages.fetch_sub(1, Ordering::Relaxed);
                }
            }
            if replaced != 0
                && let Some(pos) = inner.superseded.iter().rposition(|&p| p == replaced)
            {
                inner.superseded.remove(pos);
            }
            inner.private.remove(&page_id);
            // Must precede `page_store.free`: once the pid can be recycled,
            // a lingering overlay entry would shadow whatever the new owner
            // writes there. (`dirty` may keep the idx: a no-op map rebuild.)
            inner.staged_overlay.remove(&page_id);
        }
        self.page_cache.invalidate(page_id);
        if replaced != 0 {
            self.page_cache.invalidate(replaced);
        }
        if let Err(err) = self.page_store.free(page_id, 0) {
            tracing::warn!(
                page_id,
                error = %err,
                "refcount array abort: failed to free fresh page id"
            );
        }
    }

    fn stage_one_page(
        &self,
        page_base: StagePageBase,
        pba_pendings: &[(Pba, Pending)],
        force: bool,
        force_incref_slots: &[usize],
    ) -> Result<StagedPage> {
        let StagePageBase {
            page_idx,
            page_id,
            is_fresh,
            replaced,
            base,
        } = page_base;

        let mut page = if is_fresh {
            new_empty_data_page()
        } else {
            // The base must be the staged content when this pid is
            // still dirty from a previous fold (overlay hit) — the LRU
            // copy can be evicted and the disk copy is pre-fold, which
            // would silently drop that fold's deltas (their slot was
            // already cleared).
            match base {
                Some(staged) => (*staged).clone(),
                None => {
                    return Err(MetaDbError::Corruption(format!(
                        "resolved refcount page {page_id} has no base"
                    )));
                }
            }
        };

        let page_generation = page.header()?.generation;
        let mut max_lsn = page_generation;
        for &(pba, pending) in pba_pendings {
            let (pending_page_idx, slot) = page_offset(pba);
            debug_assert_eq!(pending_page_idx, page_idx);
            // Replay-skip: a previous checkpoint attempt may have
            // written this page's deltas to disk before failing
            // (write_meta_chain_external / manifest commit / etc.).
            // The abort path invalidates the cache and restores the
            // drained deltas; on retry, the page is re-read from disk
            // with `generation >= pending.last_lsn` for already-applied
            // slots. Skip them — re-applying would double-count.
            // Mirrors the per-op replay-skip in `RcShard::stage`. The cold
            // lifecycle fold (`force`) bypasses it — it never retries in
            // place, and the snapshot incref's `last_lsn` may legitimately
            // equal the page generation (see `stage_deltas_in_memory_force`).
            if !force && page_generation >= pending.last_lsn {
                continue;
            }
            let prev = read_entry(&page, slot);
            // A decref whose accumulated delta lands past zero is a benign
            // double-decref split across drainer cycles (the on-disk base
            // was already taken to 0 by an earlier cycle). Skip it (leave
            // the entry at its floor) instead of failing the checkpoint.
            let (new, skipped) = super::apply_delta_or_skip(prev, pending.delta, pending.last_lsn)?;
            if skipped {
                super::note_decref_underflow_skip(
                    pending.delta,
                    pending.last_lsn,
                    prev.rc,
                    "array",
                );
            }
            write_entry(&mut page, slot, new);
            if pending.last_lsn > max_lsn {
                max_lsn = pending.last_lsn;
            }
        }

        // Force-increfs: unconditional `+1`, applied AFTER the normal slot
        // deltas (so a root that also took a COW delta this cycle sees both)
        // and deliberately NOT folded into `max_lsn` — the snapshot-root
        // incref must not raise this data page's generation (siblings sharing
        // the page would then mis-skip their own folds; see
        // `stage_deltas_in_memory_with_force_increfs`). No replay-skip (the
        // incref always lands) and no underflow possible.
        for &slot in force_incref_slots {
            let prev = read_entry(&page, slot);
            let (new, _) = super::apply_delta_or_skip(prev, 1, prev.birth_lsn)?;
            write_entry(&mut page, slot, new);
        }

        let mut header = page.header()?;
        header.generation = max_lsn;
        page.write_header(&header);
        page.seal();

        // Published (overlay, then LRU) by the caller once the whole fold is
        // built: `publish_staged_deltas` / `seed_staged_deltas`.
        let sealed = Arc::new(page);
        Ok(StagedPage {
            page_id,
            page_idx,
            sealed,
            is_fresh,
            replaced,
        })
    }

    /// Persist sealed pages from a [`StagedDeltas`] to disk. Inline,
    /// non-batched form used by `RcShard::flush()` for cold callers
    /// (snapshot / drop_volume / iter_live_flushed). The checkpoint hot
    /// path appends sealed pages to a shared global vec and writes them
    /// via `page_store.write_sealed_page_runs` instead (and must call
    /// [`Self::clear_staged`] itself once that batch is durable).
    pub fn write_staged_pages(&self, staged: &StagedDeltas) -> Result<()> {
        for staged_page in &staged.pages {
            self.page_store
                .write_page(staged_page.page_id, &staged_page.sealed)?;
        }
        self.clear_staged(staged);
        Ok(())
    }

    /// Write one bounded streaming-checkpoint chunk through the refcount IO
    /// lane. The caller clears the overlay only after this returns: an Ok means
    /// every write CQE has completed, so cache eviction can safely fall through
    /// to the newly-written disk bytes even though the checkpoint-wide sync is
    /// intentionally deferred.
    pub(super) fn write_staged_page_runs(&self, staged: &StagedDeltas) -> Result<()> {
        let pages = staged
            .pages
            .iter()
            .map(|page| (page.page_id, page.sealed.clone()))
            .collect();
        self.page_store
            .write_sealed_page_runs_for_class(pages, IoLaneClass::Refcount)
    }

    /// Allocate a fresh pid per sealed delta-run segment page and write them
    /// through the refcount IO lane (durable persist path, v27). On any
    /// allocation or write failure every pid allocated by THIS call is freed, so
    /// a failed append leaks nothing. Returns the assigned pids in page order.
    /// Segment pages are immutable and read only at condense/open-replay, so
    /// they are NOT inserted into the page cache here.
    pub(super) fn write_segment_pages(&self, pages: Vec<Arc<Page>>) -> Result<Vec<PageId>> {
        let mut pids = Vec::with_capacity(pages.len());
        let mut sealed: Vec<(PageId, Arc<Page>)> = Vec::with_capacity(pages.len());
        for page in pages {
            match self.page_store.allocate() {
                Ok(pid) => {
                    pids.push(pid);
                    sealed.push((pid, page));
                }
                Err(err) => {
                    self.free_segment_pages(&pids);
                    return Err(err);
                }
            }
        }
        if let Err(err) = self
            .page_store
            .write_sealed_page_runs_for_class(sealed, IoLaneClass::Refcount)
        {
            self.free_segment_pages(&pids);
            return Err(err);
        }
        Ok(pids)
    }

    /// Batch-read + verify delta-run segment data pages (condense / open-replay).
    /// One `read_pages` submit per chunk so the decode reaches the page device as
    /// a queued high-QD batch instead of a serial `read_page` loop.
    pub(super) fn read_segment_pages(&self, pids: &[PageId]) -> Result<Vec<Page>> {
        self.page_store.read_pages(pids)
    }

    /// Free delta-run segment (or directory) pages — the abort path (pre-manifest
    /// failure) and post-condense reclaim both use this. Best-effort: a free
    /// error is logged and otherwise ignored (a leaked page is recoverable by
    /// offline verify; a spurious double-free is not). `free_lsn` stamps the
    /// deferred-free entry.
    pub(super) fn free_segment_pages(&self, pids: &[PageId]) {
        for &pid in pids {
            self.page_cache.invalidate(pid);
            if let Err(err) = self.page_store.free(pid, 0) {
                tracing::warn!(
                    page_id = pid,
                    error = %err,
                    "free_segment_pages: failed to free delta-run segment/directory page"
                );
            }
        }
    }

    /// Drop the dirty-staged overlay entries for `staged` — call ONLY
    /// once the staged page bytes are durable on disk (or from the
    /// abort path, which restores disk truth first). Removal is gated
    /// on `Arc::ptr_eq` so a newer fold's re-staging of the same pid is
    /// never clobbered by a stale clear.
    pub fn clear_staged(&self, staged: &StagedDeltas) {
        if staged.pages.is_empty() {
            return;
        }
        let mut inner = self.inner.lock();
        for staged_page in &staged.pages {
            if inner
                .staged_overlay
                .get(&staged_page.page_id)
                .is_some_and(|cur| Arc::ptr_eq(cur, &staged_page.sealed))
            {
                inner.staged_overlay.remove(&staged_page.page_id);
            }
        }
    }

    /// Snapshot of the current page table; fresh clone, takes the inner
    /// lock briefly. Caller drives `paged_meta::write_chain` outside
    /// the apply gate using this snapshot.
    pub fn page_table_snapshot(&self) -> Vec<PageId> {
        self.inner.lock().page_table.clone()
    }

    /// Read every page id owned by the durable array rooted at `meta_page_id`
    /// (either format): the page map (or legacy meta chain) and all non-hole
    /// data pages. Device open uses this to reconcile a persisted free bitmap
    /// against the published state.
    pub(crate) fn referenced_page_ids(
        page_store: &PageStore,
        meta_page_id: PageId,
    ) -> Result<Vec<PageId>> {
        let (table, mut pids) = crate::page_map::load_table_any_format(
            page_store,
            meta_page_id,
            PageMapKind::Refcount,
            PageType::RefcountArray,
            META_KEY_COUNT_MARKER,
            0,
        )?;
        pids.extend(table.into_iter().filter(|pid| *pid != 0));
        Ok(pids)
    }

    /// Roll back state mutated by [`Self::stage_deltas_in_memory`].
    /// Best-effort; failures are logged via tracing and otherwise
    /// ignored — abort runs on an error path and a subsequent
    /// `RcShard::stage` retry must converge regardless.
    pub fn abort_staged_deltas(&self, staged: &StagedDeltas, _free_lsn: Lsn) {
        for staged_page in &staged.pages {
            if staged_page.is_fresh || staged_page.replaced != 0 {
                // Fresh hole or COW copy: the previous mapping is intact.
                self.revert_fresh_pid(
                    staged_page.page_idx,
                    staged_page.page_id,
                    staged_page.replaced,
                );
            } else {
                // Private page rewritten in place, not yet written: drop the
                // overlay entry (ptr_eq gated — never clobber a newer fold's
                // re-staging) and invalidate the LRU so subsequent reads fall
                // through to disk truth (the pre-stage content).
                {
                    let mut inner = self.inner.lock();
                    if inner
                        .staged_overlay
                        .get(&staged_page.page_id)
                        .is_some_and(|cur| Arc::ptr_eq(cur, &staged_page.sealed))
                    {
                        inner.staged_overlay.remove(&staged_page.page_id);
                    }
                }
                self.page_cache.invalidate(staged_page.page_id);
            }
        }
    }

    /// Streaming checkpoints no longer retain page payload Arcs after their
    /// write CQEs complete. Fresh-hole and COW pages can still be rolled back
    /// from compact metadata (their previous mapping is intact); a private
    /// page rewritten in place keeps its folded bytes.
    pub(super) fn abort_streamed_fresh_pages(&self, pages: &[StagedPageMeta], _free_lsn: Lsn) {
        for page in pages.iter().filter(|page| page.revertible()) {
            self.revert_fresh_pid(page.page_idx, page.page_id, page.replaced);
        }
    }

    #[cfg(test)]
    pub(super) fn staged_overlay_len(&self) -> usize {
        self.inner.lock().staged_overlay.len()
    }

    /// Backing page store — used by the shard's condense / open-replay to read
    /// the segment directory chain, and by the persist-checkpoint tests.
    pub(super) fn page_store(&self) -> &Arc<PageStore> {
        &self.page_store
    }

    /// Build + write + install the map now (standalone arrays / tests; a
    /// database writes maps with its checkpoint batch). Returns whether a
    /// map was written.
    #[cfg(test)]
    pub fn flush_meta(&self) -> Result<bool> {
        let built = self.inner.lock().dirty.len();
        self.write_map_now()?;
        Ok(built > 0)
    }

    /// Iterate every (pba, RcEntry) where `rc > 0`. Order is
    /// PBA-ascending. Forces no flush — caller must ensure deltas are
    /// drained beforehand if they want a consistent view.
    pub fn iter_live(&self) -> Result<Vec<(Pba, RcEntry)>> {
        let inner = self.inner.lock();
        let page_ids: Vec<(usize, PageId, Option<Arc<Page>>)> = inner
            .page_table
            .iter()
            .enumerate()
            .filter_map(|(idx, &pid)| {
                if pid != 0 {
                    Some((idx, pid, inner.staged_overlay.get(&pid).cloned()))
                } else {
                    None
                }
            })
            .collect();
        drop(inner);
        let mut out = Vec::new();
        for (page_idx, page_id, staged) in page_ids {
            let page = match staged {
                Some(page) => page,
                None => self.page_cache.get(page_id)?,
            };
            for slot in 0..ENTRIES_PER_PAGE {
                let entry = read_entry(&page, slot);
                if entry.rc > 0 {
                    let pba = (page_idx * ENTRIES_PER_PAGE + slot) as Pba;
                    out.push((pba, entry));
                }
            }
        }
        Ok(out)
    }

    /// Visit what [`Self::iter_live`] returns on up to `threads` threads, in no
    /// order and without materialising it. For a quiescent array.
    pub(crate) fn for_each_live_parallel(
        &self,
        threads: usize,
        visit: impl Fn(Pba, RcEntry) + Sync,
    ) -> Result<()> {
        const BATCH_PAGES: usize = 256;
        let batches = self.inner.lock().page_table.len().div_ceil(BATCH_PAGES);
        crate::par::for_each_index(threads, batches, |batch| {
            let pages: Vec<(usize, PageId, Option<Arc<Page>>)> = {
                let inner = self.inner.lock();
                let pids = inner.page_table.iter().copied().enumerate();
                pids.skip(batch * BATCH_PAGES)
                    .take(BATCH_PAGES)
                    .filter(|&(_, pid)| pid != 0)
                    .map(|(idx, pid)| (idx, pid, inner.staged_overlay.get(&pid).cloned()))
                    .collect()
            };
            let on_disk = pages.iter().filter(|(_, _, staged)| staged.is_none());
            let on_disk: Vec<PageId> = on_disk.map(|&(_, pid, _)| pid).collect();
            let mut read = self.page_cache.get_many(&on_disk)?.into_iter();
            for (page_idx, _, staged) in pages {
                let page = staged.or_else(|| read.next()).expect("one page per id");
                for slot in 0..ENTRIES_PER_PAGE {
                    let entry = read_entry(&page, slot);
                    if entry.rc > 0 {
                        visit((page_idx * ENTRIES_PER_PAGE + slot) as Pba, entry);
                    }
                }
            }
            Ok(())
        })
    }

    /// Every PBA this array holds a count for is below this one.
    pub(crate) fn pba_end(&self) -> Pba {
        (self.inner.lock().page_table.len() * ENTRIES_PER_PAGE) as Pba
    }

    /// Number of data pages currently allocated (excludes the meta
    /// page and unwritten holes).
    pub fn allocated_data_pages(&self) -> usize {
        self.allocated_data_pages.load(Ordering::Relaxed)
    }
}

#[inline]
fn page_offset(pba: Pba) -> (usize, usize) {
    let pba = pba as usize;
    (pba / ENTRIES_PER_PAGE, pba % ENTRIES_PER_PAGE)
}

#[inline]
fn read_entry(page: &Page, slot: usize) -> RcEntry {
    let payload = page.payload();
    let off = slot * ENTRY_BYTES;
    let rc = u32::from_le_bytes(payload[off..off + 4].try_into().unwrap());
    let birth_lsn = u64::from_le_bytes(payload[off + 4..off + 12].try_into().unwrap());
    RcEntry { rc, birth_lsn }
}

fn decode_page_run(
    page: &Page,
    pbas: &[Pba],
    start: usize,
    end: usize,
    out: &mut [(RcEntry, Lsn)],
) -> Result<()> {
    let generation = page.header()?.generation;
    for idx in start..end {
        let (_, slot) = page_offset(pbas[idx]);
        out[idx] = (read_entry(page, slot), generation);
    }
    Ok(())
}

#[inline]
fn write_entry(page: &mut Page, slot: usize, entry: RcEntry) {
    let payload = page.payload_mut();
    let off = slot * ENTRY_BYTES;
    payload[off..off + 4].copy_from_slice(&entry.rc.to_le_bytes());
    payload[off + 4..off + 12].copy_from_slice(&entry.birth_lsn.to_le_bytes());
}

fn new_empty_data_page() -> Page {
    Page::new(PageHeader {
        page_type: PageType::RefcountArray,
        version: crate::page::PAGE_VERSION,
        key_count: DATA_KEY_COUNT_MARKER,
        flags: 0,
        generation: 0,
        // Non-L2P page: birth is meaningless here. The old header rc field is
        // gone; birth_lsn is carried only as an incidental value, never read for
        // this type.
        birth_lsn: 0,
    })
}

#[cfg(test)]
mod tests;
