//! `PagedL2p`: radix-tree L2P index over a [`PageStore`], one per shard.
//!
//! API parity with `btree::BTree` (get/insert/delete/range/flush plus
//! snapshot helpers) so `Db` can swap the implementation in place. See
//! [`format`](super::format) for the on-disk layout and addressing
//! scheme.
//!
//! The public methods take global LBAs; a tree holds only those of its shard
//! ([`L2pKeys`]), and "local" is the shard's own numbering of them.
//!
//! # Refcount + CoW model
//!
//! Identical semantics to the B+tree: every page carries a refcount,
//! snapshot take bumps the root's rc, any write path `cow_for_write`s
//! each page it touches. When a delete empties a leaf (or empties an
//! index after an upward cleanup), the emptied page is freed and the
//! parent's slot is nulled out. Root is never freed — its level stays
//! pinned for the lifetime of the tree.

use std::ops::RangeBounds;
use std::sync::Arc;

use crate::cache::{DEFAULT_PAGE_CACHE_BYTES, PageCache};
use crate::error::{MetaDbError, Result};
use crate::page_store::PageStore;
use crate::paged::cache::{DirtySnapshot, FlushedSnapshot, PageBuf};
use crate::paged::format::{
    GROUP_LBAS, GROUP_SHIFT, GROUP_SLOTS, INDEX_FANOUT, L2pKeys, L2pValue, MAX_INDEX_LEVEL,
    SLOT_LBAS, index_child_at, index_child_count, index_children, index_keys, index_set_child,
    leaf_get, leaf_write, page_level, slot_of, tree_lbas,
};
use crate::paged::leaf::Mapping;
use crate::paged::read_view::{PageIdSet, ReadView};
use crate::types::{Lsn, NULL_PAGE, PageId};

mod group;
mod helpers;
mod types;

use crate::places::pages_of;
use group::Group;
use helpers::*;
pub use types::{DiffEntry, PagedRangeIter, WarmupStats};

/// BFG: process-global count of non-clone COW-kill
/// decisions where the birth-LSN said "recycle" (page NOT snapshot-pinned) but
/// the retained page-rc still read `effective_rc > 1` ("shared"). Under a
/// correct `birth_lsn` stamp (enforced HARD by the offline
/// `verify::check_birth_shadow`) the page is genuinely unpinned and the page-rc
/// read is a force-fold-transient / stale artifact — birth is authoritative.
/// This counter + a `warn!` are the page-rc soft-warn inverted shadow: hot-path
/// observability only, NEVER a HARD assert (page-rc is force-fold-prone; a HARD
/// assert would crash mid-soak). Read by tests / soak to confirm the flip's
/// divergence profile.
pub static BIRTH_SHADOW_DANGEROUS_DIVERGENCES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// One paged L2P index tree. Not `Send` across threads without external
/// synchronisation — `Db` wraps it in `Mutex`.
pub struct PagedL2p {
    buf: PageBuf,
    root: PageId,
    root_level: u8,
    keys: L2pKeys,
    group: Group,
    next_gen: Lsn,
    private_pages: PageIdSet,
    retired_pages: PageIdSet,
    checkpoint_protected: PageIdSet,
    /// Page-deadlist witness: L2P pages displaced off the head by a shared COW
    /// in this op. `rc > 1` means the old page is still pinned by a snapshot, so
    /// it died off the head but survives for the snapshot. Drained per op by the
    /// apply / fold layer via [`take_cow_displaced`](Self::take_cow_displaced);
    /// cleared on the op error path.
    cow_displaced: Vec<crate::deadlist::DeadRecord>,
    /// BFG sticky per-clone capture threshold. `Some(B)` =
    /// this shard belongs to a clone branched at `B = branched_at_lsn`, so
    /// COW/alloc/free of its clone-private pages (`birth > B`) emit
    /// `LiveRecord`s into `live_events`; `None` = non-clone, zero overhead.
    /// Set at clone build / reopen and **never cleared** (survives promotion
    /// — promoted ex-clones keep recording, which needs).
    clone_birth_lsn: Option<Lsn>,
    /// BFG page-livelist witness: ALLOC/FREE events for this
    /// clone's clone-private L2P pages, accumulated per op and drained by
    /// the apply / fold layer via [`take_live_events`](Self::take_live_events);
    /// cleared on the op error path (mirrors `cow_displaced`). Empty unless
    /// `clone_birth_lsn` is set.
    live_events: Vec<crate::livelist::LiveRecord>,
    /// BFG: the `capture_watermark`s of the live
    /// snapshots of the NON-CLONE volume owning this shard, SORTED ascending.
    /// The birth-authoritative COW-kill decision in
    /// [`cow_for_write`](Self::cow_for_write) treats a page COW'd (dying) at lsn
    /// `D` as snapshot-pinned iff some snapshot captured it, i.e.
    /// `birth_lsn(P) <= youngest_snap_below(D)` where `youngest_snap_below(D) =
    /// max{wm : wm < D}` (snapshots with `wm >= D` were captured AFTER the page
    /// died, so they cannot reference it — critical when a death is folded LATE,
    /// e.g. by `force_compact`, after newer snapshots exist). Set per-op by the
    /// apply / fold layer (mirrors [`set_current_bfg`]) from the durable
    /// `SnapshotEntry::capture_watermark`s so the decision is identical live and
    /// on replay. For clones, `snapshot_wms` stays C's OWN snapshots — it gates
    /// the page-deadlist drain classification (`drain_page_deaths_into`), NOT the
    /// clone COW-kill (that reads `clone_cow_pinners`). Defaults to empty.
    snapshot_wms: Vec<Lsn>,
    /// BFG: the page-rc-INDEPENDENT pinner-LSN set for
    /// the CLONE COW-kill, SORTED ascending. Only meaningful when
    /// `clone_birth_lsn.is_some()`. The set is `{B_C} ∪ {capture_watermark(S) : S
    /// a live snapshot of C} ∪ {branched_at_lsn(V) : V another clone-lineage
    /// volume, branched_at_lsn(V) > B_C}` (built by `Db::clone_cow_pinners`). A
    /// clone page P dying at `D` is snapshot-pinned iff some pinner `p` has
    /// `birth_lsn(P) <= p < D` — i.e. `birth_lsn(P) <= youngest_clone_pinner_below(D)`.
    /// Kept SEPARATE from `snapshot_wms` so widening it for the COW-kill does not
    /// perturb the deadlist drain (which must stay C-own-snapshots). Set per-op by
    /// the apply / fold layer alongside `set_snapshot_wms`; empty on replay
    /// (durable pages are `checkpoint_protected`, so the term must not fire) and
    /// for non-clones. The `effective_rc > 1` page-rc floor is kept ALONGSIDE this
    /// term until page-rc removal (inverted shadow), so the term can only ADD preservation.
    clone_cow_pinners: Vec<Lsn>,
}

pub(crate) struct Checkpoint {
    pub(crate) root: PageId,
    dirty: DirtySnapshot,
    private_pages: PageIdSet,
    retired_pages: PageIdSet,
}

impl Checkpoint {
    /// Pids this checkpoint's root stops referencing; freed once a manifest
    /// naming the root is durable.
    pub(crate) fn retired_page_ids(&self) -> impl Iterator<Item = PageId> + '_ {
        self.retired_pages.iter().copied()
    }

    pub(crate) fn write_dirty_pages(&self) -> Result<FlushedSnapshot> {
        let flushed = self.dirty.write()?;
        Ok(flushed)
    }

    /// Sample-phase dirty page count for this shard — number of pages
    /// the in-gate `begin_checkpoint` snapshotted to be written out by
    /// the post-gate IO phase. Drives the
    /// `flush_sample_l2p_dirty_pages` metric.
    pub(crate) fn dirty_pages_count(&self) -> usize {
        self.dirty.pages_count()
    }

    pub(crate) fn private_pages(&self) -> Vec<PageId> {
        let mut pages: Vec<_> = self.private_pages.iter().copied().collect();
        pages.sort_unstable();
        pages
    }

    pub(crate) fn retired_pages(&self) -> Vec<PageId> {
        let mut pages: Vec<_> = self.retired_pages.iter().copied().collect();
        pages.sort_unstable();
        pages
    }
}

impl PagedL2p {
    fn finish_op<T>(&mut self, result: Result<T>) -> Result<T> {
        self.buf.flush_read_overlay_updates();
        self.buf.evict_clean_pages();
        result
    }

    pub(crate) fn finish_batch_apply(&mut self) -> Result<()> {
        self.finish_op(Ok(()))
    }

    pub(crate) fn set_exclusive_read_overlay_mutation(&mut self, enabled: bool) {
        self.buf.set_exclusive_read_overlay_mutation(enabled);
    }

    /// Fresh empty tree holding every LBA there is, its root born at LSN 1.
    pub fn create(page_store: Arc<PageStore>) -> Result<Self> {
        let page_cache = Arc::new(PageCache::new(page_store.clone(), DEFAULT_PAGE_CACHE_BYTES));
        Self::create_with_cache(page_store, page_cache, L2pKeys::WHOLE, 1)
    }

    /// Create a fresh empty tree for `keys` sharing an existing `PageCache`. Births
    /// the empty root at `root_lsn` (the volume's `created_lsn`). Birthing
    /// the page header at the volume's `created_lsn` keeps the "a
    /// snapshot's created_lsn >= birth_lsn of every page it captures"
    /// invariant the page-deadlist recording filter relies on
    /// (`drain_page_deaths_into`: record a page death iff
    /// `birth <= youngest_snapshot.created`). The bootstrap volume has
    /// `created_lsn == 0`, so birthing its roots at lsn 1 would put them
    /// above any snapshot taken before the first op (`created_lsn == 0`),
    /// dropping the death record at the snapshot's drop. (Per-L2P-page
    /// refcounting was deleted, BFG.)
    pub fn create_with_cache(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        keys: L2pKeys,
        root_lsn: Lsn,
    ) -> Result<Self> {
        let mut buf = PageBuf::with_cache(page_store, page_cache);
        let root = buf.alloc_index(root_lsn, 1, keys)?;
        buf.flush()?;
        Ok(Self {
            buf,
            root,
            root_level: 1,
            keys,
            group: Group::default(),
            // Keep the generation watermark strictly above the root's
            // birth so later stamps stay monotonic.
            next_gen: root_lsn + 1,
            private_pages: PageIdSet::default(),
            retired_pages: PageIdSet::default(),
            checkpoint_protected: PageIdSet::default(),
            cow_displaced: Vec::new(),
            clone_birth_lsn: None,
            live_events: Vec::new(),
            snapshot_wms: Vec::new(),
            clone_cow_pinners: Vec::new(),
        })
    }

    /// Re-attach to an existing tree whose root is at `root`. The root page
    /// tells its level and whose keys the tree holds.
    pub fn open(page_store: Arc<PageStore>, root: PageId, next_gen: Lsn) -> Result<Self> {
        let page_cache = Arc::new(PageCache::new(page_store.clone(), DEFAULT_PAGE_CACHE_BYTES));
        Self::open_with_cache(page_store, page_cache, root, next_gen)
    }

    pub fn open_with_cache(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        root: PageId,
        next_gen: Lsn,
    ) -> Result<Self> {
        let mut buf = PageBuf::with_cache(page_store, page_cache);
        let root_page = buf.read(root)?;
        let root_level = page_level(root_page)?;
        let keys = index_keys(root_page)?;
        if !(1..=MAX_INDEX_LEVEL).contains(&root_level) {
            return Err(MetaDbError::Corruption(format!(
                "paged: root {root} has level {root_level}, not 1..={MAX_INDEX_LEVEL}"
            )));
        }
        Ok(Self {
            buf,
            root,
            root_level,
            keys,
            group: Group::default(),
            next_gen,
            private_pages: PageIdSet::default(),
            retired_pages: PageIdSet::default(),
            checkpoint_protected: PageIdSet::default(),
            cow_displaced: Vec::new(),
            clone_birth_lsn: None,
            live_events: Vec::new(),
            snapshot_wms: Vec::new(),
            clone_cow_pinners: Vec::new(),
        })
    }

    /// Current root page id.
    pub fn root(&self) -> PageId {
        self.root
    }

    /// Current root level, 1..=MAX_INDEX_LEVEL.
    pub fn root_level(&self) -> u8 {
        self.root_level
    }

    /// Whose keys this tree holds.
    pub fn keys(&self) -> L2pKeys {
        self.keys
    }

    fn local(&self, lba: u64) -> Result<u64> {
        self.keys.local(lba).ok_or_else(|| wrong_shard(lba, self.keys))
    }

    /// Next unused generation / LSN stamp. Exposed so the `Db`
    /// aggregate can compute the max generation across shards for
    /// manifest commits.
    pub fn next_generation(&self) -> Lsn {
        self.next_gen
    }

    /// `birth_lsn` of the current root page = the highest lsn folded into this
    /// shard's tree (the root is re-COW'd with the op's lsn on every fold), i.e.
    /// the exact fold-watermark of the captured root. The snapshot capture uses
    /// `max` over the shard roots as the durable `SnapshotEntry::capture_watermark`
    /// (the birth COW-kill oracle's operand — NOT `last_applied_lsn`, which races
    /// ahead of the fold under concurrency). `NULL_PAGE` root (empty shard) → 0.
    /// Read-only (`buf.read` needs `&mut self` for cache bookkeeping only).
    pub(crate) fn root_birth_lsn(&mut self) -> Result<Lsn> {
        if self.root == NULL_PAGE {
            return Ok(0);
        }
        Ok(self.buf.read(self.root)?.birth_lsn())
    }

    /// Bump `next_gen` if the caller's LSN watermark has advanced past
    /// it. Called from `Db` when a commit's LSN exceeds the tree's
    /// counter so subsequent page stamps stay monotonic.
    pub fn advance_next_gen(&mut self, lsn: Lsn) {
        if lsn >= self.next_gen {
            self.next_gen = lsn + 1;
        }
    }

    /// No-op retained for call-site stability. Per-L2P-page refcounting was
    /// deleted (BFG), so the op's BFG no longer threads down to a
    /// page-rc ring slot. The argument is ignored.
    pub fn set_current_bfg(&mut self, _bfg: crate::types::Bfg) {}

    /// Underlying page store handle (shared with `Db` for free-list
    /// inspection, etc.).
    pub fn page_store(&self) -> &Arc<PageStore> {
        self.buf.page_store()
    }

    pub fn page_cache(&self) -> &Arc<crate::cache::PageCache> {
        self.buf.page_cache()
    }

    /// Diagnostic snapshot of in-memory bookkeeping sizes per shard.
    /// Cheap (`HashSet/HashMap::len`); intended for OOM triage / soak
    /// dashboards. Returns (private_pages, retired_pages, pagebuf_total,
    /// pagebuf_dirty).
    pub fn growth_summary(&self) -> (usize, usize, usize, usize) {
        (
            self.private_pages.len(),
            self.retired_pages.len(),
            self.buf.len(),
            self.buf.dirty_count(),
        )
    }

    /// Capture a `ReadView` snapshot of the current tree state plus
    /// every still-dirty page Arc. Apply calls this before dropping
    /// `shard.tree.write()` so lock-free readers see post-apply state
    /// — the overlay must include pages COW'd by this apply because
    /// `PagedL2p::flush` (which is what makes them visible via
    /// `page_cache`) only runs every 50 ms from onyx's
    /// `durability-watermark`.
    pub fn snapshot_read_view(&self) -> ReadView {
        self.view_of(self.root, self.root_level)
    }

    fn view_of(&self, root: PageId, root_level: u8) -> ReadView {
        ReadView::new(
            root,
            root_level,
            self.keys,
            self.buf.read_overlay(),
            self.buf.page_cache().clone(),
        )
    }

    fn alloc_leaf_private(&mut self, generation: Lsn) -> Result<PageId> {
        let pid = self.buf.alloc_leaf(generation)?;
        self.private_pages.insert(pid);
        // v19 livelist: a fresh clone-private leaf is born at `generation`.
        self.push_live_alloc(pid, generation);
        Ok(pid)
    }

    fn alloc_index_private(&mut self, generation: Lsn, level: u8) -> Result<PageId> {
        let pid = self.buf.alloc_index(generation, level, self.keys)?;
        self.private_pages.insert(pid);
        // v19 livelist: a fresh clone-private index page is born at `generation`.
        self.push_live_alloc(pid, generation);
        Ok(pid)
    }

    fn cow_for_write(&mut self, pid: PageId, lsn: Lsn) -> Result<PageId> {
        // Read the page's immutable `birth_lsn` ONCE, only when needed: clones
        // need it for the livelist FREE classification; non-clones with a live
        // snapshot need it for the snapshot watermark birth COW-kill decision; and a non-clone
        // CLONE SOURCE (page-rc removal: `clone_cow_pinners` non-empty even with no own
        // snapshot — see `clone_cow_pinners_from`) needs it so the clone-source
        // pin compares the REAL birth, not 0. Omitting `clone_cow_pinners` here
        // would read `birth = 0`, making `0 <= youngest_clone_pinner` ALWAYS
        // true (over-COW every page) AND stamping `birth_lsn = 0` into the
        // `cow_displaced` deadlist record → a later non-clone deadlist drop
        // mis-classifies it (`dl_record_freed`) = premature free / completeness
        // hole. A truly independent non-clone with no snapshots and no clones in
        // the system keeps the read-free hot path (`clone_cow_pinners` empty).
        let need_birth = self.clone_birth_lsn.is_some()
            || !self.snapshot_wms.is_empty()
            || !self.clone_cow_pinners.is_empty();
        let birth = if need_birth {
            self.buf.read(pid)?.birth_lsn()
        } else {
            0
        };
        let old_birth = if self.clone_birth_lsn.is_some() {
            Some(birth)
        } else {
            None
        };

        // BFG: the COW-kill decision. A page is
        // "snapshot-pinned" — its old version must be PRESERVED on overwrite
        // (it "dies off the head" and stays alive for a snapshot) — vs PRIVATE
        // to the live volume (recyclable in place).
        //   * CLONE (`clone_birth_lsn.is_some()`): clone COW-kill — page-rc-INDEPENDENT
        //     pinner-LSN operand, `birth <= youngest_clone_pinner_below(lsn)`.
        //     The pinner set
        //     (`clone_cow_pinners`, fed by `Db::clone_cow_pinners`) is
        //     `{B_C} ∪ {C's live snapshot capture_watermarks} ∪ {descendant
        //     branch points}` — the page-rc-independent completion of "P is
        //     shared with a survivor". The `{B_C}` term pins origin pages
        //     (`birth <= B_C`, shared with the parent); the descendant branch
        //     points pin born>B_C pages a survivor clone (incl. a PROMOTED
        //     ex-clone whose `parent_vol_ord` is cleared) still references after
        //     C's own snapshot is dropped — the descendant-share premature-free case a pure-birth
        //     `max(B_C, youngest_snap(C))` operand misses (`clone_birth_shadow`).
        //     page-rc removal dropped the legacy `effective_rc > 1` floor (page-rc deleted):
        //     the pinner-set term is now the sole, authoritative clone operand.
        //     Benign origin-fallthrough over-COW: an origin page that
        //     became C-exclusive (`birth <= B_C`, rc==1) is preserved rather than
        //     recycled — correctness-safe, reclaimed by orphan-reclaim; the
        //     shadow does NOT flag this direction. NO drain perturbation: the
        //     deadlist classification keeps reading `snapshot_wms` (C's own
        //     snapshots), not this wider set.
        //   * NON-CLONE: birth-authoritative. A page COW'd (dying) at `lsn` is
        //     snapshot-pinned iff some snapshot captured it, i.e.
        //     `birth_lsn(P) <= youngest_snap_below(lsn)` where
        //     `youngest_snap_below(lsn) = max{wm : wm < lsn}` over the live
        //     snapshots' `capture_watermark`s. Filtering by `wm < lsn` is
        //     LOAD-BEARING: a snapshot with `wm >= lsn` was CAPTURED AFTER this
        //     page died (its roots fold past the page's death), so it cannot
        //     reference the old page — including it over-pins a HEAD-only
        //     transient whose death is folded LATE (e.g. `force_compact` after
        //     newer snapshots exist), leaking a deadlist orphan the drop shadow
        //     rejects. `None` (no snapshot with wm<lsn) = never pinned; `wm==0`
        //     is a real genesis snapshot.
        //
        //     `!private_pages.contains(pid)` is LOAD-BEARING and the birth-model
        //     equal of legacy `effective_rc > 1` for the lazy-incref case: a page
        //     PRIVATE to the current (uncommitted) batch was COW'd/alloc'd this
        //     cycle, so no committed snapshot can reference it — a snapshot only
        //     ever captures the committed root. Without this gate an intra-fold
        //     INTERMEDIATE page trips a false pin: when one fold cycle folds two
        //     leaf ops that share an index page, op#1 COWs the index → a private
        //     pid stamped `birth = op#1.inserts_max_lsn` (an OLD write lsn), then
        //     op#2 re-COWs it. That intermediate pid is born+retired entirely
        //     within a fold cycle LATER than the youngest snapshot's capture, so
        //     it is reachable from NO snapshot — yet its stale `birth <= youngest`
        //     would send it to the SHARED (preserve+deadlist) arm instead of
        //     RECYCLE, leaking an orphan the drop-time page-deadlist later tries
        //     to free (the premature-free the structural shadow rejects). page-rc
        //     never hit this: a private page had `effective_rc == 1`.
        // page-rc removal COW-kill (non-clone): the birth-pin `birth <= youngest_snap_below(lsn)
        // && !private` is the SOLE operand — the legacy `effective_rc > 1` page-rc
        // floor is DELETED. The birth term equals the old `rc > 1` pinning on
        // every reachable state: a snapshot `S` captures page `P` iff
        // `birth(P) <= capture_watermark(S)` (= max of S's captured root births,
        // sampled under `tree.write()` after the take-snapshot quiesce), and the
        // per-op `snapshot_wms` is fetched FRESH under `apply_gate`/`drop_gate`
        // each op — warmed by `finish_pending_snapshots` before any op that could
        // fold a death past S's watermark runs — so the cache cannot lag a
        // snapshot able to pin a not-yet-folded death (the only under-pin the
        // floor ever guarded). The `!private` gate above already excludes the
        // intra-batch transients the old `rc == 1` exclusion covered. The
        // page-rc-INDEPENDENT `check_birth_shadow` / `check_same_pages`
        // oracles are the HARD tripwire now that the inverted shadow is gone.
        let snapshot_pinned = match self.clone_birth_lsn {
            // clone COW-kill CLONE arm: the page-rc-independent clone pinner-set term.
            // `youngest_clone_pinner_below` reads `clone_cow_pinners` ({B_C} ∪
            // own-snaps ∪ descendant branches), NOT `snapshot_wms`. page-rc removal dropped
            // the legacy `effective_rc > 1` floor (page-rc is deleted): the
            // pinner-set is now the sole, authoritative clone COW-kill operand.
            Some(_) => match self.youngest_clone_pinner_below(lsn) {
                None => false,
                Some(s) => birth <= s && !self.private_pages.contains(&pid),
            },
            // NON-CLONE arm: birth-authoritative. page-rc removal dropped the `effective_rc
            // > 1` floor; the pin is `birth <= max(youngest_snap_below(lsn),
            // youngest_clone_pinner_below(lsn)) && !private`. The clone term is
            // the page-rc removal replacement for the rc floor's clone-SOURCE coverage: a
            // non-clone volume that shares L2P pages with a clone (of a possibly
            // already-dropped snapshot) is fed every clone's branch point in
            // `clone_cow_pinners` (see `clone_cow_pinners_from`), so an origin
            // page born at/before a clone's branch is preserved, not recycled
            // under it (repro_drop_free). Empty when no clones exist.
            None => {
                let pin = self
                    .youngest_snap_below(lsn)
                    .into_iter()
                    .chain(self.youngest_clone_pinner_below(lsn))
                    .max();
                match pin {
                    None => false,
                    Some(s) => birth <= s && !self.private_pages.contains(&pid),
                }
            }
        };

        if !snapshot_pinned {
            // RECYCLE arm: the page is private to the live volume. The sub-case
            // is chosen by `private_pages` / `checkpoint_protected` /
            // `already_touched_by_lsn` — NOT by rc — so these are unchanged from
            // the legacy `effective_rc <= 1` arms; only the top gate moved to
            // `snapshot_pinned`.
            if self.private_pages.contains(&pid) {
                // `checkpoint_protected` is a DURABILITY pin orthogonal to BOTH
                // snapshots and page-rc: the just-committed on-disk checkpoint
                // still points at this exact `pid`, so clobbering its bytes in
                // place would corrupt the tree a crash would replay from. Copy
                // + retire UNCONDITIONALLY — must never be gated on birth/rc.
                if self.checkpoint_protected.contains(&pid) {
                    let new_pid = self.buf.clone_private(pid, lsn)?;
                    self.private_pages.remove(&pid);
                    self.private_pages.insert(new_pid);
                    self.retired_pages.insert(pid);
                    if let Some(ob) = old_birth {
                        self.push_live_free(pid, ob, lsn);
                    }
                    self.push_live_alloc(new_pid, lsn);
                    return Ok(new_pid);
                }
                return Ok(pid);
            }
            let already_touched_by_lsn = self.buf.read(pid)?.generation() >= lsn;
            if already_touched_by_lsn {
                let new_pid = self.buf.cow_for_write(pid, lsn)?;
                if new_pid != pid {
                    self.private_pages.remove(&pid);
                    self.private_pages.insert(new_pid);
                    if let Some(ob) = old_birth {
                        self.push_live_free(pid, ob, lsn);
                    }
                    self.push_live_alloc(new_pid, lsn);
                }
                return Ok(new_pid);
            }
            let new_pid = self.buf.clone_private(pid, lsn)?;
            self.private_pages.remove(&pid);
            self.private_pages.insert(new_pid);
            self.retired_pages.insert(pid);
            if let Some(ob) = old_birth {
                self.push_live_free(pid, ob, lsn);
            }
            self.push_live_alloc(new_pid, lsn);
            return Ok(new_pid);
        }

        // SHARED (snapshot_pinned): `pid` is pinned by a snapshot, so cloning it
        // leaves the old version alive for that snapshot — it "dies off the
        // head" here. Capture `(pid, birth, death=lsn)` BEFORE the COW consumes
        // the slot; the apply / fold layer drains it into the HEAD page-deadlist.
        // `PageBuf::cow_for_write` always copies now (per-L2P-page refcounting
        // was deleted, BFG): the birth decision above is the sole,
        // authoritative "shared" test, so the copy is unconditional — `new_pid`
        // is always a fresh page (`new_pid != pid`), the `cow_displaced` record
        // is always captured, and the old version is preserved for the snapshot.
        let new_pid = self.buf.cow_for_write(pid, lsn)?;
        if new_pid != pid {
            self.private_pages.insert(new_pid);
            self.cow_displaced.push(crate::deadlist::DeadRecord {
                pba: pid,
                birth_lsn: birth,
                death_lsn: lsn,
            });
            // v19 livelist: if the OLD shared page was itself clone-private
            // (`birth > B`) it just left the clone's live tree → FREE. Origin
            // pages (`birth <= B`) are not livelist members (they ride the
            // snapshot deadlist via `cow_displaced`). The new copy is born at
            // `lsn > B` → ALLOC. (Both no-ops for non-clones.)
            self.push_live_free(pid, birth, lsn);
            self.push_live_alloc(new_pid, lsn);
        }
        Ok(new_pid)
    }

    /// Drain the page-deadlist witness accumulated by this op's shared
    /// COWs (BFG). Called by the apply / compactor-fold layer
    /// after the op's rc deltas commit; each record whose
    /// `birth_lsn <= youngest_snap` is appended to the volume's HEAD
    /// page-deadlist. Records carry the dying `PageId` in `DeadRecord.pba`.
    pub(crate) fn take_cow_displaced(&mut self) -> Vec<crate::deadlist::DeadRecord> {
        std::mem::take(&mut self.cow_displaced)
    }

    /// BFG: arm (or disarm) this shard's per-clone livelist
    /// capture threshold. `Some(B)` makes alloc/COW/free of its clone-private
    /// pages (`birth > B`) emit `LiveRecord`s. Sticky: set once at clone build
    /// / reopen, never cleared (covers promoted ex-clones). Idempotent.
    pub(crate) fn set_clone_birth_lsn(&mut self, threshold: Option<Lsn>) {
        self.clone_birth_lsn = threshold;
    }

    /// True iff this shard belongs to a clone-lineage volume (the COW-kill keeps
    /// page-rc; the page-deadlist drain must separate snapshot deaths from
    /// clone-private deaths by birth).
    #[inline]
    pub(crate) fn is_clone(&self) -> bool {
        self.clone_birth_lsn.is_some()
    }

    /// BFG: set this shard's live-snapshot
    /// `capture_watermark`s (the operand of the birth-authoritative non-clone
    /// COW-kill decision in [`cow_for_write`](Self::cow_for_write)). Caller
    /// passes the watermarks in any order; stored SORTED ascending for
    /// [`youngest_snap_below`](Self::youngest_snap_below). Set per-op by the
    /// apply / fold layer (alongside [`set_current_bfg`]) from the durable
    /// `SnapshotEntry::capture_watermark`s so the COW decision is identical live
    /// and on replay. No-op effect for clones (the COW path keeps page-rc when
    /// `clone_birth_lsn.is_some()`).
    pub(crate) fn set_snapshot_wms(&mut self, mut wms: Vec<Lsn>) {
        wms.sort_unstable();
        self.snapshot_wms = wms;
    }

    /// `max{wm : wm < lsn}` over the live snapshot watermarks, or `None`. This
    /// is the youngest snapshot that was CAPTURED before a page dying at `lsn`
    /// died — the only ones that could reference the old page (see
    /// [`cow_for_write`](Self::cow_for_write)). `snapshot_wms` is sorted, so the
    /// answer is the entry just below the `partition_point`.
    #[inline]
    pub(crate) fn youngest_snap_below(&self, lsn: Lsn) -> Option<Lsn> {
        let i = self.snapshot_wms.partition_point(|&w| w < lsn);
        if i == 0 {
            None
        } else {
            Some(self.snapshot_wms[i - 1])
        }
    }

    /// BFG: set this clone shard's COW-kill pinner-LSN
    /// set (`{B_C} ∪ own-snap watermarks ∪ descendant branch points`, built by
    /// [`Db::clone_cow_pinners`]). Stored SORTED ascending for
    /// [`youngest_clone_pinner_below`](Self::youngest_clone_pinner_below). Fed
    /// per-op alongside [`set_snapshot_wms`](Self::set_snapshot_wms); empty for
    /// non-clones and on replay. SEPARATE from `snapshot_wms` so the deadlist
    /// drain (`drain_page_deaths_into`, C-own-snapshots) is untouched.
    pub(crate) fn set_clone_cow_pinners(&mut self, mut pinners: Vec<Lsn>) {
        pinners.sort_unstable();
        self.clone_cow_pinners = pinners;
    }

    /// `max{p : p < lsn}` over [`clone_cow_pinners`](Self::clone_cow_pinners), or
    /// `None`. The clone COW-kill (`cow_for_write`) preserves a page dying at
    /// `lsn` iff `birth <= youngest_clone_pinner_below(lsn)` — i.e. some pinner
    /// `p` with `birth <= p < lsn` (a pinner created at/after `lsn` sees the new
    /// version, not the old). Sorted, so the answer is just below the
    /// `partition_point`.
    #[inline]
    pub(crate) fn youngest_clone_pinner_below(&self, lsn: Lsn) -> Option<Lsn> {
        let i = self.clone_cow_pinners.partition_point(|&p| p < lsn);
        if i == 0 {
            None
        } else {
            Some(self.clone_cow_pinners[i - 1])
        }
    }

    /// Drain the page-livelist witness accumulated by this op's clone-private
    /// allocs / COWs / frees (BFG). Called by the apply / fold
    /// layer after the op's rc deltas commit; each record is appended to the
    /// clone's in-memory `page_live_list`. Always empty for non-clones.
    pub(crate) fn take_live_events(&mut self) -> Vec<crate::livelist::LiveRecord> {
        std::mem::take(&mut self.live_events)
    }

    /// Record the birth of a clone-private page (`birth = lsn > B`). No-op for
    /// non-clones (`clone_birth_lsn == None`).
    fn push_live_alloc(&mut self, new_pid: PageId, lsn: Lsn) {
        if let Some(b) = self.clone_birth_lsn
            && lsn > b
        {
            self.live_events.push(crate::livelist::LiveRecord {
                pid: new_pid,
                birth_lsn: lsn,
                event_lsn: lsn,
                kind: crate::livelist::LiveKind::Alloc,
            });
        }
    }

    /// Record the death of a page version iff it was itself clone-private
    /// (`old_birth > B`); origin pages (`birth <= B`) are not in the livelist
    /// (they ride the snapshot deadlist). No-op for non-clones.
    fn push_live_free(&mut self, old_pid: PageId, old_birth: Lsn, event_lsn: Lsn) {
        if let Some(b) = self.clone_birth_lsn
            && old_birth > b
        {
            self.live_events.push(crate::livelist::LiveRecord {
                pid: old_pid,
                birth_lsn: old_birth,
                event_lsn,
                kind: crate::livelist::LiveKind::Free,
            });
        }
    }

    fn free_detached(&mut self, pid: PageId, generation: Lsn) -> Result<()> {
        // v19 livelist: a page being detached/freed (delete emptied it) leaves
        // the clone's live tree. If it was clone-private (`birth > B`) emit a
        // FREE. Read birth before any forget; clones only (zero overhead else).
        if self.clone_birth_lsn.is_some() {
            let birth = self.buf.read(pid)?.birth_lsn();
            self.push_live_free(pid, birth, generation);
        }
        if self.checkpoint_protected.contains(&pid) {
            self.private_pages.remove(&pid);
            self.retired_pages.insert(pid);
            self.buf.forget(pid);
        } else if self.private_pages.remove(&pid) {
            self.buf.free(pid, generation)?;
        } else {
            self.retired_pages.insert(pid);
            self.buf.forget(pid);
        }
        Ok(())
    }

    pub fn checkpoint_committed(&mut self, generation: Lsn) -> Result<()> {
        let retired: Vec<PageId> = self.retired_pages.iter().copied().collect();
        for pid in retired {
            self.buf.free(pid, generation)?;
            self.retired_pages.remove(&pid);
        }
        self.private_pages.clear();
        self.finish_op(Ok(()))
    }

    pub(crate) fn begin_checkpoint(&mut self) -> Checkpoint {
        let private_pages = self.private_pages.clone();
        let retired_pages = self.retired_pages.clone();
        self.checkpoint_protected
            .extend(private_pages.iter().copied());
        Checkpoint {
            root: self.root,
            dirty: self.buf.dirty_snapshot(),
            private_pages,
            retired_pages,
        }
    }

    pub(crate) fn install_flushed_checkpoint_page(
        &mut self,
        flushed: &FlushedSnapshot,
        page_idx: usize,
    ) -> Option<(PageId, bool)> {
        self.buf.install_flushed_snapshot_page(flushed, page_idx)
    }

    /// Snapshot currently-dirty pages for an out-of-band writeback pass.
    ///
    /// Cheap: clones each `Slot::Dirty` Arc into the returned snapshot
    /// without touching `private_pages` / `retired_pages` /
    /// `checkpoint_protected`. The caller may drop the per-shard tree
    /// lock between this and `install_writeback` so the seal + IO step
    /// runs without serialising commit traffic.
    ///
    /// Background writeback is a *content-only* optimisation: pages get
    /// pushed to disk earlier than the next `flush()` would, so the
    /// flush itself sees a much smaller dirty set. Lifecycle bookkeeping
    /// (private/retired sets, checkpoint_lsn, manifest commit) stays in
    /// `Db::flush` — writeback never advances the durable checkpoint.
    pub(crate) fn writeback_dirty_snapshot(&self) -> DirtySnapshot {
        self.buf.dirty_snapshot()
    }

    /// Bounded variant of [`writeback_dirty_snapshot`]: gather at most
    /// `max` dirty pages. The streaming flusher uses this so each
    /// `install_writeback` only holds `tree.write()` long enough for
    /// `max` pages, keeping the install lock-hold below the level that
    /// would starve foreground commit apply on the same shard.
    pub(crate) fn writeback_dirty_snapshot_capped(&self, max: usize) -> DirtySnapshot {
        self.buf.dirty_snapshot_capped(max)
    }

    /// Install a writeback that has already been written and synced.
    ///
    /// For each page whose `Slot::Dirty(Arc)` still pointer-equals the
    /// snapshot's clone, drop the dirty entry (subsequent reads fault
    /// from disk / shared `PageCache`). Pages whose Arc was re-mutated
    /// during the IO window stay dirty for the next pass to retry.
    /// Returns `(promoted, kept_dirty)`.
    pub(crate) fn install_writeback(&mut self, flushed: &FlushedSnapshot) -> (usize, usize) {
        let mut promoted = 0;
        let mut kept = 0;
        for idx in 0..flushed.pages_count() {
            match self.buf.install_flushed_snapshot_page(flushed, idx) {
                Some((_, true)) => promoted += 1,
                Some((_, false)) => kept += 1,
                None => {}
            }
        }
        (promoted, kept)
    }

    /// Number of pages currently in `Slot::Dirty`. Used by writeback
    /// schedulers to skip shards with nothing to flush.
    pub(crate) fn dirty_page_count(&self) -> usize {
        self.buf.dirty_count()
    }

    /// Release the PageBuf's unused batch-allocation reserve. Shutdown owns the
    /// required quiescence; normal checkpoint and writeback paths must retain
    /// the reserve so subsequent COWs avoid the global allocator lock.
    pub(crate) fn release_unused_allocations(&mut self, generation: Lsn) -> Result<usize> {
        self.buf.release_unused_allocations(generation)
    }

    /// Pages [`Self::checkpoint_committed`] will free (superseded since the
    /// last checkpoint).
    pub(crate) fn retired_page_ids(&self) -> Vec<PageId> {
        self.retired_pages.iter().copied().collect()
    }

    /// Ids the tree's allocation pool reserved but has not used yet.
    pub(crate) fn unused_allocation_ids(&self) -> Vec<PageId> {
        self.buf.unused_allocation_ids()
    }

    /// See [`crate::paged::cache::PageBuf::begin_batch_window`].
    pub(crate) fn begin_batch_window(&self) -> std::sync::Arc<parking_lot::Mutex<PageIdSet>> {
        self.buf.begin_batch_window()
    }

    pub(crate) fn checkpoint_retired_page_committed(&mut self, pid: PageId) -> Option<PageId> {
        if self.retired_pages.remove(&pid) {
            self.buf.detach_for_free(pid);
            Some(pid)
        } else {
            None
        }
    }

    pub(crate) fn checkpoint_private_page_committed(&mut self, pid: PageId, flushed_clean: bool) {
        if flushed_clean {
            self.private_pages.remove(&pid);
        }
        self.checkpoint_protected.remove(&pid);
    }

    pub(crate) fn finish_checkpoint_commit_step(&mut self, mut budget: usize) -> Result<bool> {
        let processed = self.buf.flush_read_overlay_updates_budget(budget);
        budget = budget.saturating_sub(processed);
        if self.buf.has_read_overlay_updates() {
            return Ok(false);
        }

        if budget > 0 {
            self.buf.evict_clean_pages_budget(budget);
        }
        Ok(!self.buf.has_clean_pages())
    }

    pub(crate) fn abort_checkpoint(&mut self, checkpoint: &Checkpoint) {
        for pid in &checkpoint.private_pages {
            self.checkpoint_protected.remove(pid);
        }
    }

    /// Run the structural checker over the whole tree.
    pub fn check_invariants(&self) -> Result<()> {
        crate::paged::invariants::check_tree(self.buf.page_store(), self.root)
    }

    /// Walk every index page reachable from the current root and pin
    /// it in the shared page cache. Leaves are skipped — their total
    /// byte count typically exceeds available memory, and random-get
    /// latency is bounded by index misses, not leaf misses.
    ///
    /// Level by level from the root, so a pin budget (shared by all trees) that
    /// runs out leaves the upper levels pinned; the walk then stops and returns
    /// `skipped_budget = true`. The caller can inspect the returned stats to
    /// decide whether to raise `Config::index_pin_bytes`.
    ///
    /// Idempotent: pinning a pinned page again is a no-op. Reads every index
    /// page, in batches: a large volume has hundreds of thousands.
    pub fn warmup_index_pages(&mut self) -> Result<WarmupStats> {
        let mut stats = WarmupStats::default();
        if self.root == NULL_PAGE {
            return Ok(stats);
        }
        let cache = self.buf.page_cache().clone();
        let mut nodes = vec![self.root];
        for level in (1..=self.root_level).rev() {
            let mut children = Vec::new();
            for batch in nodes.chunks(INDEX_FANOUT) {
                for (&pid, page) in batch.iter().zip(cache.get_many(batch)?) {
                    expect_page_level(&page, pid, level, "paged::warmup_index_pages")?;
                    if !cache.pin(pid, page.clone()) {
                        stats.skipped_budget = true;
                        return Ok(stats);
                    }
                    stats.pages_pinned += 1;
                    if level > 1 {
                        children.extend(index_children(&page).map(|(_, child)| child));
                    }
                }
            }
            nodes = children;
        }
        Ok(stats)
    }

    /// Populate the shared cache with every page reachable from this tree's
    /// current root. Unlike [`Self::warmup_index_pages`], leaves are included
    /// and nothing is pinned; callers must first prove the complete metadata
    /// working set fits in the configured cache.
    pub(crate) fn warmup_all_pages(&self) -> Result<u64> {
        if self.root == NULL_PAGE {
            return Ok(0);
        }

        const READ_BATCH_PAGES: usize = 4096;
        let cache = self.buf.page_cache().clone();
        let mut frontier = vec![(self.root, self.root_level)];
        let mut seen = PageIdSet::default();
        seen.insert(self.root);
        let mut cursor = 0usize;

        while cursor < frontier.len() {
            let end = (cursor + READ_BATCH_PAGES).min(frontier.len());
            let batch: Vec<(PageId, u8)> = frontier[cursor..end].to_vec();
            let ids: Vec<PageId> = batch.iter().map(|(pid, _)| *pid).collect();
            let pages = cache.get_many(&ids)?;
            for ((pid, level), page) in batch.into_iter().zip(pages) {
                expect_page_level(page.as_ref(), pid, level, "paged::warmup_all_pages")?;
                if level == 0 {
                    continue;
                }
                for (_, child) in index_children(&page) {
                    if seen.insert(child) {
                        frontier.push((child, level - 1));
                    }
                }
            }
            cursor = end;
        }

        Ok(seen.len() as u64)
    }

    // -------- read path --------------------------------------------------

    /// Point lookup. `None` if `lba` is not mapped. Sees the pages the tree
    /// has changed and not written yet.
    pub fn get(&self, lba: u64) -> Result<Option<L2pValue>> {
        self.get_at_level(self.root, self.root_level, lba)
    }

    /// Point lookup against a snapshot's root.
    pub fn get_at(&self, root: PageId, lba: u64) -> Result<Option<L2pValue>> {
        let level = self.buf.with_page_read_only(root, page_level)?;
        self.get_at_level(root, level, lba)
    }

    fn get_at_level(&self, root: PageId, root_level: u8, lba: u64) -> Result<Option<L2pValue>> {
        let lba = self.local(lba)?;
        if lba >= tree_lbas(root_level) {
            return Ok(None);
        }
        let mut current = root;
        for level in (1..=root_level).rev() {
            let child = self.buf.with_page_read_only(current, |page| {
                expect_page_level(page, current, level, "paged::get index")?;
                Ok(index_child_at(page, slot_of(lba, level)))
            })?;
            if child == NULL_PAGE {
                return Ok(None);
            }
            current = child;
        }
        self.buf.with_page_read_only(current, |leaf| {
            expect_page_level(leaf, current, 0, "paged::get leaf")?;
            leaf_get(leaf, lba)
        })
    }

    // -------- write path -------------------------------------------------

    /// Insert or overwrite `lba`. Returns the previous value if the
    /// slot was mapped. Uses a tree-internal monotonic stamp for cow's
    /// gen-guard; callers running under a WAL apply should prefer
    /// [`insert_at_lsn`](Self::insert_at_lsn) so cross-tree cow on a
    /// page shared post-`clone_volume` uses the op's real WAL LSN and
    /// gets both cross-tree safety and replay idempotency.
    pub fn insert(&mut self, lba: u64, value: L2pValue) -> Result<Option<L2pValue>> {
        let generation = self.advance_gen();
        self.insert_at_lsn(lba, value, generation)
    }

    /// Variant of [`insert`](Self::insert) stamped with the given WAL LSN. The
    /// tree's internal `next_gen` is bumped past `lsn` to keep the manifest's
    /// `max_generation` invariant.
    pub fn insert_at_lsn(
        &mut self,
        lba: u64,
        value: L2pValue,
        lsn: Lsn,
    ) -> Result<Option<L2pValue>> {
        let result = self.apply_one_deferred_finish(lba, Some(value), lsn);
        self.finish_op(result)
    }

    /// Remove `lba`'s mapping. Returns the previous value, or `None` if
    /// the slot was unmapped. Frees pages along the path that become
    /// empty as a result. See [`insert`](Self::insert) on why the WAL
    /// apply path should call [`delete_at_lsn`](Self::delete_at_lsn)
    /// instead.
    pub fn delete(&mut self, lba: u64) -> Result<Option<L2pValue>> {
        let generation = self.advance_gen();
        self.delete_at_lsn(lba, generation)
    }

    /// Variant of [`delete`](Self::delete) stamped with the WAL op's
    /// LSN; see [`insert_at_lsn`](Self::insert_at_lsn).
    pub fn delete_at_lsn(&mut self, lba: u64, lsn: Lsn) -> Result<Option<L2pValue>> {
        let result = self.apply_one_deferred_finish(lba, None, lsn);
        self.finish_op(result)
    }

    /// [`Self::apply_group_deferred_finish`] for one LBA.
    pub(crate) fn apply_one_deferred_finish(
        &mut self,
        lba: u64,
        value: Option<L2pValue>,
        lsn: Lsn,
    ) -> Result<Option<L2pValue>> {
        Ok(self.apply_group_deferred_finish(&[(lba, value)], lsn)?[0])
    }

    /// Set the mappings of some LBAs of one group (equal `lba >> GROUP_SHIFT`),
    /// `None` removing one, and return what each of them found. Every leaf of
    /// the group is written at most once, and nothing at all if there was
    /// nothing to remove. A value that no leaf can hold is refused before
    /// anything is changed.
    ///
    /// [`Self::finish_batch_apply`] must follow after the last one of a batch.
    pub(crate) fn apply_group_deferred_finish(
        &mut self,
        entries: &[(u64, Option<L2pValue>)],
        lsn: Lsn,
    ) -> Result<Vec<Option<L2pValue>>> {
        self.advance_next_gen(lsn);
        let result = self.apply_group(entries, lsn);
        self.finalize_deferred_finish(result)
    }

    fn apply_group(
        &mut self,
        entries: &[(u64, Option<L2pValue>)],
        lsn: Lsn,
    ) -> Result<Vec<Option<L2pValue>>> {
        let Some(&(first_lba, _)) = entries.first() else {
            return Ok(Vec::new());
        };
        let base = self.local(first_lba)? & !(GROUP_LBAS as u64 - 1);
        let old = self.group_slots(base)?;

        self.group.reset(&old);
        for &(lba, _) in entries {
            if lba >> GROUP_SHIFT != first_lba >> GROUP_SHIFT {
                return Err(MetaDbError::Corruption(format!(
                    "paged::apply_group: LBAs {first_lba} and {lba} are not of one group"
                )));
            }
            let slot = lba as usize % GROUP_LBAS / SLOT_LBAS;
            if self.group.knows(slot) {
                continue;
            }
            let (place, pid) = pages_of(&old, NULL_PAGE)
                .find(|(place, _)| place.range().contains(&slot))
                .expect("a slot that is not known has a leaf");
            self.group.read(place, pid, self.buf.read(pid)?)?;
        }
        let mut changed = false;
        let mut previous = Vec::with_capacity(entries.len());
        for (lba, value) in entries {
            let new = value.as_ref().map_or(Ok(Mapping::NONE), Mapping::parse)?;
            let was = &mut self.group.mappings[*lba as usize % GROUP_LBAS];
            changed |= was.mapped || new.mapped;
            previous.push(was.get());
            *was = new;
        }
        if !changed {
            return Ok(previous);
        }
        let leaves = self.group.lay_out(&old)?;

        while base >= tree_lbas(self.root_level) {
            self.grow_root(lsn)?;
        }
        let root = self.cow_for_write(self.root, lsn)?;
        let mut above = Vec::with_capacity(MAX_INDEX_LEVEL as usize);
        let mut parent = root;
        for level in (2..=self.root_level).rev() {
            let slot = slot_of(base, level);
            let child = match index_child_at(self.buf.read(parent)?, slot) {
                NULL_PAGE => self.alloc_index_private(lsn, level - 1)?,
                child => self.cow_for_write(child, lsn)?,
            };
            index_set_child(self.buf.modify(parent, lsn)?, slot, child);
            above.push((parent, slot));
            parent = child;
        }

        // A page id keeps standing for the same LBAs: snapshots, clones and
        // readers with an older root find it by its place in the tree.
        let mut new = old;
        for (place, pid) in pages_of(&old, NULL_PAGE) {
            if !self.group.knows(place.first) {
                continue;
            }
            let copy = self.cow_for_write(pid, lsn)?;
            if leaves.iter().any(|leaf| leaf.place == place) {
                new[place.range()].fill(copy);
            } else {
                self.free_detached(copy, lsn)?;
                new[place.range()].fill(NULL_PAGE);
            }
        }
        for leaf in &leaves {
            let slots = &mut new[leaf.place.range()];
            if slots[0] == NULL_PAGE {
                slots.fill(self.alloc_leaf_private(lsn)?);
            }
            let page = self.buf.modify(slots[0], lsn)?;
            leaf_write(page, leaf.place.slots, leaf.mapped, &leaf.payload[..]);
        }
        let page = self.buf.modify(parent, lsn)?;
        for (slot, &pid) in new.iter().enumerate() {
            index_set_child(page, slot_of(base, 1) + slot, pid);
        }

        // Unlink index pages left without a child, up to the root, which stays.
        while index_child_count(self.buf.read(parent)?) == 0 {
            let Some((node, slot)) = above.pop() else {
                break;
            };
            self.free_detached(parent, lsn)?;
            index_set_child(self.buf.modify(node, lsn)?, slot, NULL_PAGE);
            parent = node;
        }
        self.root = root;
        Ok(previous)
    }

    /// The slots of the group at local LBA `base`.
    fn group_slots(&mut self, base: u64) -> Result<[PageId; GROUP_SLOTS]> {
        let mut slots = [NULL_PAGE; GROUP_SLOTS];
        if base >= tree_lbas(self.root_level) {
            return Ok(slots);
        }
        let mut pid = self.root;
        for level in (1..=self.root_level).rev() {
            let page = self.buf.read(pid)?;
            expect_page_level(page, pid, level, "paged::apply_group index")?;
            let slot = slot_of(base, level);
            if level == 1 {
                slots = std::array::from_fn(|i| index_child_at(page, slot + i));
                break;
            }
            pid = index_child_at(page, slot);
            if pid == NULL_PAGE {
                break;
            }
        }
        Ok(slots)
    }

    /// On error, drop the COW-death / livelist witnesses: the operation's page
    /// deaths never became durable, and a retry must not replay them. A
    /// successful one leaves them for the apply / fold layer.
    fn finalize_deferred_finish<T>(&mut self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.cow_displaced.clear();
            self.live_events.clear();
        }
        result
    }

    fn grow_root(&mut self, generation: Lsn) -> Result<()> {
        if self.root_level >= MAX_INDEX_LEVEL {
            return Err(MetaDbError::Corruption(format!(
                "paged: tree growth would exceed MAX_INDEX_LEVEL={MAX_INDEX_LEVEL}"
            )));
        }
        let new_level = self.root_level + 1;
        let new_root = self.alloc_index_private(generation, new_level)?;
        // `index_set_child` doesn't touch refcounts; the old root moves
        // from being pointed to by "the live tree" to being pointed to
        // by the new root at slot 0 — same single live-tree parent.
        index_set_child(self.buf.modify(new_root, generation)?, 0, self.root);
        self.root = new_root;
        self.root_level = new_level;
        Ok(())
    }

    // -------- range scan -------------------------------------------------

    /// Range scan against the current root.
    pub fn range<R: RangeBounds<u64>>(&mut self, range: R) -> Result<PagedRangeIter> {
        self.range_at(self.root, range)
    }

    /// Range scan against a snapshot root. Used by `Db`'s
    /// `collect_range_for_roots`.
    pub fn range_at<R: RangeBounds<u64>>(
        &mut self,
        root: PageId,
        range: R,
    ) -> Result<PagedRangeIter> {
        let level = self.buf.read_level(root)?;
        self.finish_batch_apply()?;
        self.view_of(root, level).range(range)
    }

    // -------- snapshot helpers ------------------------------------------

    /// Compute the diff between two subtrees. Onyx does not use this
    /// on the hot path — callers are snapshot diff tools — so the
    /// implementation is a simple "collect both subtrees, merge sorted
    /// streams". Returns entries in ascending key order.
    pub fn diff_subtrees(&mut self, a: PageId, b: PageId) -> Result<Vec<DiffEntry>> {
        let a_items: Vec<(u64, L2pValue)> = self.range_at(a, ..)?.collect::<Result<Vec<_>>>()?;
        let b_items: Vec<(u64, L2pValue)> = self.range_at(b, ..)?.collect::<Result<Vec<_>>>()?;
        let mut out = Vec::new();
        merge_diff_into(&a_items, &b_items, &mut out);
        self.finish_op(Ok(out))
    }

    /// Streaming range scan. **Today this materialises its result upfront**
    /// (same implementation as [`PagedL2p::range`]) — the public surface is
    /// exposed now so callers can code against the "stream" API while a
    /// buffer-journal replay commit swaps the body to a lazy frame-stack walker without
    /// touching any callsite. The `PagedRangeIter` yields items in
    /// ascending key order either way.
    ///
    /// Semantically equivalent to `range` for now; the distinction is
    /// forward-looking.
    pub fn range_stream<R: RangeBounds<u64>>(&mut self, range: R) -> Result<PagedRangeIter> {
        self.range(range)
    }

    // -------- lifecycle --------------------------------------------------

    /// Persist all dirty pages. Must be called before the caller
    /// commits a new root pointer to the manifest.
    pub fn flush(&mut self) -> Result<()> {
        let result = self.buf.flush();
        self.finish_op(result)
    }

    #[cfg(test)]
    fn cached_pages_for_test(&self) -> usize {
        self.buf.len()
    }

    fn advance_gen(&mut self) -> Lsn {
        let g = self.next_gen;
        self.next_gen = self
            .next_gen
            .checked_add(1)
            .expect("paged::next_gen overflowed u64");
        g
    }
}

pub(super) fn wrong_shard(lba: u64, keys: L2pKeys) -> MetaDbError {
    MetaDbError::Corruption(format!(
        "LBA {lba} is not in L2P shard {} of {}",
        keys.shard(),
        keys.shards()
    ))
}

pub(super) fn expect_page_level(
    page: &crate::page::Page,
    pid: PageId,
    expected_level: u8,
    context: &'static str,
) -> Result<()> {
    let actual = page_level(page)?;
    if actual != expected_level {
        return Err(MetaDbError::Corruption(format!(
            "{context}: page {pid} has level {actual}, expected {expected_level}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
