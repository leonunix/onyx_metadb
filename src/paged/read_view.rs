//! Lock-free L2P read snapshot. Reader path: clone the published
//! `Arc<ReadView>`, walk via `overlay → page_cache` without taking
//! any shard lock.
//!
//! Two non-obvious invariants:
//! - **Overlay must include unflushed dirty pages.** Apply COWs new
//!   pages into `PagedL2p.buf.pages` but flush/checkpoint runs on the
//!   async checkpoint cadence. Between publish and flush
//!   the new pid isn't on disk and isn't in `page_cache`; if the
//!   reader cache-missed it, `page_store.read_page` would decode
//!   garbage. Snapshot safety against later live mutations comes
//!   from `Slot::Dirty(Arc<Page>)` + `Arc::make_mut` in
//!   `PageBuf::modify`.
//! - **Reader must hold an epoch pin.** Flush is the only path that
//!   physically frees L2P pages (`tree.checkpoint_committed` →
//!   `page_store.free`). The pin keeps deferred reclaim from freeing
//!   pids while a stale ReadView still references them.

use std::collections::{HashMap, HashSet};
use std::hash::BuildHasherDefault;
use std::ops::{Range, RangeBounds};
use std::sync::{Arc, OnceLock};

use crate::cache::PageCache;
use crate::error::Result;
use crate::page::Page;
use crate::paged::PagedRangeIter;
use crate::paged::format::{
    INDEX_FANOUT, L2pKeys, L2pValue, SLOT_LBAS, SLOT_SHIFT, index_child_at, index_children,
    index_keys, leaf_for_each_at, leaf_get, leaf_lbas, page_level, slot_lbas, slot_of, tree_lbas,
};
use crate::paged::tree::{expect_page_level, wrong_shard};
use crate::types::{NULL_PAGE, PageId};

pub use crate::u64_hash::SplitMix64Hasher as PageIdHasher;

pub const READ_OVERLAY_SHARDS: usize = 1024;
const READ_OVERLAY_SHARD_MASK: u64 = READ_OVERLAY_SHARDS as u64 - 1;

pub type PageIdMap<V> = HashMap<PageId, V, BuildHasherDefault<PageIdHasher>>;
pub type PageIdSet = HashSet<PageId, BuildHasherDefault<PageIdHasher>>;
pub type ReadOverlayShard = PageIdMap<Arc<Page>>;

#[derive(Clone)]
pub struct ReadOverlay {
    shards: Arc<Vec<Arc<ReadOverlayShard>>>,
}

impl Default for ReadOverlay {
    fn default() -> Self {
        Self::empty_shared()
    }
}

impl ReadOverlay {
    pub fn empty_shared() -> Self {
        static EMPTY: OnceLock<ReadOverlay> = OnceLock::new();
        EMPTY
            .get_or_init(|| Self::from_shards(Self::empty_shards()))
            .clone()
    }

    pub fn empty_shards() -> Vec<Arc<ReadOverlayShard>> {
        let mut shards = Vec::with_capacity(READ_OVERLAY_SHARDS);
        for _ in 0..READ_OVERLAY_SHARDS {
            shards.push(Arc::new(ReadOverlayShard::default()));
        }
        shards
    }

    pub fn from_shards(shards: Vec<Arc<ReadOverlayShard>>) -> Self {
        debug_assert_eq!(shards.len(), READ_OVERLAY_SHARDS);
        Self {
            shards: Arc::new(shards),
        }
    }

    pub fn shard_idx(pid: PageId) -> usize {
        (pid & READ_OVERLAY_SHARD_MASK) as usize
    }

    pub fn len(&self) -> usize {
        self.shards.iter().map(|shard| shard.len()).sum()
    }

    pub fn contains_key(&self, pid: PageId) -> bool {
        self.shards[Self::shard_idx(pid)].contains_key(&pid)
    }

    pub fn get(&self, pid: PageId) -> Option<&Arc<Page>> {
        self.shards[Self::shard_idx(pid)].get(&pid)
    }
}

/// Cheap-to-clone (`Arc`-wrapped) lock-free snapshot of a paged L2P
/// tree, capturing both the root pointer and any dirty pages the apply
/// hasn't yet flushed.
///
/// The methods take and return global LBAs. A tree holds those of one shard and
/// is indexed by the shard's local numbering, which keeps their order, so a
/// range of the one is a range of the other.
#[derive(Clone)]
pub struct ReadView {
    root: PageId,
    root_level: u8,
    keys: L2pKeys,
    overlay: ReadOverlay,
    page_cache: Arc<PageCache>,
}

impl ReadView {
    pub fn new(
        root: PageId,
        root_level: u8,
        keys: L2pKeys,
        overlay: ReadOverlay,
        page_cache: Arc<PageCache>,
    ) -> Self {
        Self {
            root,
            root_level,
            keys,
            overlay,
            page_cache,
        }
    }

    pub fn root(&self) -> PageId {
        self.root
    }

    pub fn root_level(&self) -> u8 {
        self.root_level
    }

    pub fn overlay_len(&self) -> usize {
        self.overlay.len()
    }

    pub fn page_cache(&self) -> &Arc<PageCache> {
        &self.page_cache
    }

    fn local(&self, lba: u64) -> Result<u64> {
        self.keys.local(lba).ok_or_else(|| wrong_shard(lba, self.keys))
    }

    /// Point lookup. `None` if `lba` is not mapped at this snapshot.
    pub fn get(&self, lba: u64) -> Result<Option<L2pValue>> {
        let lba = self.local(lba)?;
        match self.leaf_of(lba)? {
            NULL_PAGE => Ok(None),
            leaf => self.with_page_at_level(leaf, 0, "read_view::get leaf", |leaf| {
                leaf_get(leaf, lba)
            }),
        }
    }

    /// The leaf that covers local LBA `lba`, `NULL_PAGE` if there is none.
    fn leaf_of(&self, lba: u64) -> Result<PageId> {
        if lba >= tree_lbas(self.root_level) {
            return Ok(NULL_PAGE);
        }
        let mut pid = self.root;
        for level in (1..=self.root_level).rev() {
            pid = self.with_page(pid, |page| Ok(index_child_at(page, slot_of(lba, level))))?;
            if pid == NULL_PAGE {
                break;
            }
        }
        Ok(pid)
    }

    /// Batched point lookup. Walks each LBA independently; callers
    /// route through this when they have an already-bucketed slice for
    /// one shard.
    pub fn multi_get(&self, lbas: &[u64]) -> Result<Vec<Option<L2pValue>>> {
        let mut out = vec![None; lbas.len()];
        if lbas.is_empty() {
            return Ok(out);
        }
        let indices: Vec<usize> = (0..lbas.len()).collect();
        self.multi_get_into(lbas, &indices, &mut out)?;
        Ok(out)
    }

    pub(crate) fn multi_get_into(
        &self,
        lbas: &[u64],
        indices: &[usize],
        out: &mut [Option<L2pValue>],
    ) -> Result<()> {
        if let [idx] = indices {
            out[*idx] = self.get(lbas[*idx])?;
            return Ok(());
        }
        if self.try_multi_get_same_leaf(lbas, indices, out)? {
            return Ok(());
        }

        // One walk per slot of a leaf parent.
        struct SlotWalk {
            first: u64,
            current: PageId,
            members: Vec<(usize, u64)>, // (out index, local LBA)
        }

        let mut active: Vec<SlotWalk> = Vec::with_capacity(indices.len());
        let mut by_slot: HashMap<u64, usize> = HashMap::with_capacity(indices.len().min(256));
        for &out_idx in indices {
            let lba = self.local(lbas[out_idx])?;
            if lba >= tree_lbas(self.root_level) {
                continue;
            }
            let pos = *by_slot.entry(lba >> SLOT_SHIFT).or_insert_with(|| {
                active.push(SlotWalk {
                    first: lba,
                    current: self.root,
                    members: Vec::new(),
                });
                active.len() - 1
            });
            active[pos].members.push((out_idx, lba));
        }

        const CONTEXT: &str = "read_view::multi_get";
        for level in (1..=self.root_level).rev() {
            let pages = self.pages_at_level(active.iter().map(|walk| walk.current), level, CONTEXT)?;
            for (walk, page) in active.iter_mut().zip(&pages) {
                walk.current = index_child_at(page, slot_of(walk.first, level));
            }
            active.retain(|walk| walk.current != NULL_PAGE);
        }
        let leaves = self.pages_at_level(active.iter().map(|walk| walk.current), 0, CONTEXT)?;
        for (walk, leaf) in active.iter().zip(&leaves) {
            for &(out_idx, lba) in &walk.members {
                out[out_idx] = leaf_get(leaf, lba)?;
            }
        }
        Ok(())
    }

    fn try_multi_get_same_leaf(
        &self,
        lbas: &[u64],
        indices: &[usize],
        out: &mut [Option<L2pValue>],
    ) -> Result<bool> {
        let Some((&first_idx, rest)) = indices.split_first() else {
            return Ok(true);
        };
        let slot = lbas[first_idx] >> SLOT_SHIFT;
        if rest.iter().any(|&idx| lbas[idx] >> SLOT_SHIFT != slot) {
            return Ok(false);
        }
        let first = self.local(lbas[first_idx])?;
        let leaf = self.leaf_of(first)?;
        if leaf == NULL_PAGE {
            return Ok(true);
        }
        self.with_page_at_level(leaf, 0, "read_view::try_multi_get_same_leaf", |leaf| {
            for &idx in indices {
                // The low bits of a local LBA are those of the global one, and
                // a leaf looks at no others beyond its own size.
                let in_slot = SLOT_LBAS as u64 - 1;
                out[idx] = leaf_get(leaf, first & !in_slot | lbas[idx] & in_slot)?;
            }
            Ok(())
        })?;
        Ok(true)
    }

    /// Range scan against this published snapshot. The scan is eager
    /// like `PagedL2p::range`, but it walks `ReadView` pages through the
    /// dirty overlay / shared cache and never takes the live tree write
    /// lock. Callers must hold an epoch pin while iterating so deferred
    /// page reclaim cannot free pages still reachable from this view.
    pub fn range<R: RangeBounds<u64>>(&self, range: R) -> Result<PagedRangeIter> {
        let mut items = Vec::new();
        self.for_each_range(range, |lba, value| {
            items.push((lba, value));
            Ok(())
        })?;
        Ok(PagedRangeIter::new(items))
    }

    /// Walk a range without materialising or sorting the results. Shards are
    /// already independent in the higher-level caller, and background scanners
    /// such as GC only need to inspect every live mapping once.
    pub fn for_each_range<R, F>(&self, range: R, mut f: F) -> Result<()>
    where
        R: RangeBounds<u64>,
        F: FnMut(u64, L2pValue) -> Result<()>,
    {
        let range = self.keys.local_range(&range);
        self.for_each_range_inner(self.root, self.root_level, 0, &range, &mut f)
    }

    fn for_each_range_inner<F>(
        &self,
        pid: PageId,
        level: u8,
        base: u64,
        range: &Range<u64>,
        f: &mut F,
    ) -> Result<()>
    where
        F: FnMut(u64, L2pValue) -> Result<()>,
    {
        if level == 0 {
            return self.with_page_at_level(pid, 0, "read_view::for_each_range leaf", |leaf| {
                let base = base & !(leaf_lbas(leaf)? as u64 - 1);
                leaf_for_each_at(leaf, |at, value| {
                    let lba = base + at;
                    if range.contains(&lba) {
                        f(self.keys.global(lba), value)?;
                    }
                    Ok(())
                })
            });
        }
        let children =
            self.with_page_at_level(pid, level, "read_view::for_each_range index", |page| {
                Ok(children_in(page, level, base, range))
            })?;
        for (base, child) in children {
            self.for_each_range_inner(child, level - 1, base, range, f)?;
        }
        Ok(())
    }

    /// The first LBA of the first slot of a leaf parent that ends at or after
    /// `from` and has a leaf. Index pages only; the leaf may map nothing there.
    pub(crate) fn next_leaf_base(&self, from: u64) -> Result<Option<u64>> {
        let from = self.keys.local_from(from);
        let found = self.next_slot_with_leaf(self.root, self.root_level, 0, from)?;
        Ok(found.map(|lba| self.keys.global(lba)))
    }

    fn next_slot_with_leaf(
        &self,
        pid: PageId,
        level: u8,
        base: u64,
        from: u64,
    ) -> Result<Option<u64>> {
        if level == 0 {
            return Ok(Some(base));
        }
        let children = self.with_page_at_level(pid, level, "read_view::next_leaf_base", |page| {
            Ok(child_slots_in(page, level, base, &(from..u64::MAX)))
        })?;
        for (base, child) in children {
            if let Some(found) = self.next_slot_with_leaf(child, level - 1, base, from)? {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    /// Load every page a walk of `range` touches into the shared cache, each
    /// level in batches, so the walk itself reads nothing.
    pub(crate) fn warm_range(&self, range: &impl RangeBounds<u64>) -> Result<()> {
        const CONTEXT: &str = "read_view::warm_range";
        let range = self.keys.local_range(range);
        let mut nodes = vec![(0, self.root)];
        for level in (1..=self.root_level).rev() {
            let mut children = Vec::new();
            for batch in nodes.chunks(INDEX_FANOUT) {
                let pages = self.pages_at_level(batch.iter().map(|&(_, pid)| pid), level, CONTEXT)?;
                for (&(base, _), page) in batch.iter().zip(&pages) {
                    children.extend(children_in(page, level, base, &range));
                }
            }
            nodes = children;
        }
        for batch in nodes.chunks(INDEX_FANOUT) {
            self.pages_at_level(batch.iter().map(|&(_, pid)| pid), 0, CONTEXT)?;
        }
        Ok(())
    }

    /// Every level-1 index page that has something at or after `from`. The work
    /// list of a parallel full scan, see [`Self::visit_leaf_parent`]. Each index
    /// level is read in batches.
    pub(crate) fn leaf_parents(&self, from: u64) -> Result<Vec<LeafParent>> {
        let from = self.keys.local_from(from);
        let range = from..u64::MAX;
        let mut nodes = vec![(0, self.root)];
        for level in (2..=self.root_level).rev() {
            let mut children = Vec::new();
            for batch in nodes.chunks(INDEX_FANOUT) {
                let pids = batch.iter().map(|&(_, pid)| pid);
                let pages = self.pages_at_level(pids, level, "read_view::leaf_parents")?;
                for (&(base, _), page) in batch.iter().zip(&pages) {
                    children.extend(children_in(page, level, base, &range));
                }
            }
            nodes = children;
        }
        Ok(nodes.into_iter().map(|(base, pid)| LeafParent { base, pid, from }).collect())
    }

    /// Visit every leaf under one [`Self::leaf_parents`] entry that has something
    /// at or after its `from`, except those `wanted` rejects (asked once per page,
    /// `pid` included). `f` gets the first LBA of the leaf, counted within the shard
    /// ([`Self::lba_of`]), and how many LBAs at its start are below `from`.
    /// The up to 256 leaves are read as one batch, so a scan's queue depth does not
    /// depend on its thread count; they do not push the ones in use out of the cache.
    ///
    /// `wanted` is not asked about a page that is visited only in part: it may keep
    /// track of what a scan of several trees is done with, and another tree may have
    /// the rest of this page.
    pub(crate) fn visit_leaf_parent(
        &self,
        parent: &LeafParent,
        wanted: impl Fn(PageId) -> bool,
        f: impl Fn(&Page, u64, u64) -> Result<()>,
    ) -> Result<()> {
        const CONTEXT: &str = "read_view::visit_leaf_parent";
        let below = parent.from.saturating_sub(parent.base);
        if below == 0 && !wanted(parent.pid) {
            return Ok(());
        }
        let index = self.pages_at_level([parent.pid], 1, CONTEXT)?;
        let mut leaves = Vec::with_capacity(INDEX_FANOUT);
        let mut starts = Vec::with_capacity(INDEX_FANOUT);
        let mut cut = None;
        for (slots, leaf) in index_children(&index[0]) {
            let [first, end] = [slots.start, slots.end].map(|slot| slot as u64 * slot_lbas(1));
            if first >= below {
                if wanted(leaf) {
                    leaves.push(leaf);
                    starts.push(parent.base + first);
                }
            } else if end > below {
                cut = Some((leaf, parent.base + first, below - first));
            }
        }
        let leaves = self.load_pages(leaves, 0, CONTEXT, PageCache::get_many_for_scan)?;
        leaves.iter().zip(starts).try_for_each(|(leaf, start)| f(leaf, start, 0))?;
        if let Some((leaf, start, below)) = cut {
            f(&self.pages_at_level([leaf], 0, CONTEXT)?[0], start, below)?;
        }
        Ok(())
    }

    /// The LBA of the volume that is `local` counted within the shard.
    pub(crate) fn lba_of(&self, local: u64) -> u64 {
        self.keys.global(local)
    }

    /// Visit every mapping of `range` that no tree in `others` maps at the same
    /// LBA to the same value, in LBA order. Subtrees shared with one of them
    /// are skipped unread, so comparing a snapshot with what was taken or
    /// written since costs what they do not share. Each level is read in
    /// batches. All trees belong to the same shard.
    pub(crate) fn for_each_not_in(
        &self,
        range: &Range<u64>,
        others: &[PinView],
        mut f: impl FnMut(u64, L2pValue) -> Result<()>,
    ) -> Result<()> {
        const CONTEXT: &str = "read_view::for_each_not_in";
        debug_assert!(others.iter().all(|other| other.view.keys == self.keys));
        let range = &self.keys.local_range(range);
        // Per other tree: its mappings below this do not count.
        let from: Vec<u64> = others.iter().map(|o| self.keys.local_from(o.from)).collect();
        let mut nodes = vec![ComparedNode {
            base: 0,
            pid: self.root,
            others: others
                .iter()
                .map(|other| other.view.leftmost_node(self.root_level))
                .collect::<Result<_>>()?,
        }];
        for level in (0..=self.root_level).rev() {
            nodes.retain(|node| {
                !from.iter().zip(&node.others).any(|(&from, &pid)| pid == node.pid && from <= node.base)
            });
            let mut children = Vec::new();
            for batch in nodes.chunks(INDEX_FANOUT) {
                let pages = self.pages_at_level(batch.iter().map(|node| node.pid), level, CONTEXT)?;
                let mut other_pages = Vec::with_capacity(others.len());
                for (i, other) in others.iter().enumerate() {
                    let present = batch.iter().map(|node| node.others[i]);
                    let present = present.filter(|&pid| pid != NULL_PAGE);
                    other_pages.push(other.view.pages_at_level(present, level, CONTEXT)?.into_iter());
                }
                for (node, page) in batch.iter().zip(&pages) {
                    let counterparts: Vec<Option<Arc<Page>>> = other_pages
                        .iter_mut()
                        .zip(&node.others)
                        .map(|(pages, &pid)| (pid != NULL_PAGE).then(|| pages.next()).flatten())
                        .collect();
                    if level > 0 {
                        for (base, pid) in child_slots_in(page, level, node.base, range) {
                            let slot = slot_of(base, level);
                            let others = others
                                .iter()
                                .zip(&counterparts)
                                .map(|(other, page)| match page {
                                    Some(page) => index_child_at(page, slot),
                                    // A shorter tree joins in at its root.
                                    None if base == 0 && other.view.root_level == level - 1 => {
                                        other.view.root
                                    }
                                    None => NULL_PAGE,
                                })
                                .collect();
                            children.push(ComparedNode { base, pid, others });
                        }
                        continue;
                    }
                    // Leaves of different sizes can be in the same place, so
                    // they are compared slot by slot.
                    'values: for lba in node.base..node.base + SLOT_LBAS as u64 {
                        if !range.contains(&lba) {
                            continue;
                        }
                        let Some(value) = leaf_get(page, lba)? else {
                            continue;
                        };
                        for (&from, leaf) in from.iter().zip(&counterparts) {
                            if let Some(leaf) = leaf
                                && from <= lba
                                && leaf_get(leaf, lba)?.is_some_and(|v| v.is_same_mapping(&value))
                            {
                                continue 'values;
                            }
                        }
                        f(self.keys.global(lba), value)?;
                    }
                }
            }
            nodes = children;
        }
        Ok(())
    }

    /// The page at `level` that covers LBA 0; `NULL_PAGE` if there is none or
    /// the tree is not that high.
    fn leftmost_node(&self, level: u8) -> Result<PageId> {
        let mut pid = self.root;
        for above in (level + 1..=self.root_level).rev() {
            if pid == NULL_PAGE {
                break;
            }
            pid = self.with_page_at_level(pid, above, "read_view::leftmost_node", |page| {
                Ok(index_child_at(page, 0))
            })?;
        }
        Ok(if level > self.root_level { NULL_PAGE } else { pid })
    }

    /// Batched [`Self::with_page_at_level`]: overlay first (an unflushed page
    /// is nowhere else), the rest through the shared cache in one request.
    fn pages_at_level(
        &self,
        pids: impl IntoIterator<Item = PageId>,
        expected_level: u8,
        context: &'static str,
    ) -> Result<Vec<Arc<Page>>> {
        self.load_pages(pids, expected_level, context, PageCache::get_many)
    }

    fn load_pages(
        &self,
        pids: impl IntoIterator<Item = PageId>,
        expected_level: u8,
        context: &'static str,
        load: fn(&PageCache, &[PageId]) -> Result<Vec<Arc<Page>>>,
    ) -> Result<Vec<Arc<Page>>> {
        let pids: Vec<PageId> = pids.into_iter().collect();
        let mut pages: Vec<Option<Arc<Page>>> =
            pids.iter().map(|&pid| self.overlay.get(pid).cloned()).collect();
        let missing: Vec<PageId> = pids
            .iter()
            .zip(&pages)
            .filter_map(|(&pid, page)| page.is_none().then_some(pid))
            .collect();
        let mut loaded = load(&self.page_cache, &missing)?.into_iter();
        for page in pages.iter_mut().filter(|page| page.is_none()) {
            *page = loaded.next();
        }
        pids.iter()
            .zip(pages)
            .map(|(&pid, page)| {
                let page = page.expect("get_many returns one page per id");
                expect_page_level(&page, pid, expected_level, context)?;
                Ok(page)
            })
            .collect()
    }

    fn with_page<T>(&self, pid: PageId, f: impl FnOnce(&Page) -> Result<T>) -> Result<T> {
        if let Some(arc) = self.overlay.get(pid) {
            return f(arc.as_ref());
        }
        let page = self.page_cache.get(pid)?;
        f(page.as_ref())
    }

    fn with_page_at_level<T>(
        &self,
        pid: PageId,
        expected_level: u8,
        context: &'static str,
        f: impl FnOnce(&Page) -> Result<T>,
    ) -> Result<T> {
        self.with_page(pid, |page| {
            expect_page_level(page, pid, expected_level, context)?;
            f(page)
        })
    }

    /// View of a root whose whole tree is on disk, such as a snapshot's.
    pub(crate) fn of_durable_root(root: PageId, page_cache: &Arc<PageCache>) -> Result<Self> {
        let page = page_cache.get(root)?;
        let (level, keys) = (page_level(&page)?, index_keys(&page)?);
        Ok(Self::new(root, level, keys, ReadOverlay::default(), page_cache.clone()))
    }
}

/// A tree [`ReadView::for_each_not_in`] compares with; its mappings below
/// `from` do not count.
pub(crate) struct PinView {
    pub(crate) view: Arc<ReadView>,
    pub(crate) from: u64,
}

impl PinView {
    pub(crate) fn maps(&self, lba: u64, value: &L2pValue) -> Result<bool> {
        Ok(self.from <= lba && self.view.get(lba)?.is_some_and(|v| v.is_same_mapping(value)))
    }
}

/// A page to visit and, per compared tree, the page in the same place
/// (`NULL_PAGE`: none).
struct ComparedNode {
    base: u64,
    pid: PageId,
    others: Vec<PageId>,
}

/// See [`ReadView::leaf_parents`].
pub(crate) struct LeafParent {
    /// Its first LBA, counted within the shard like `from`.
    base: u64,
    pid: PageId,
    from: u64,
}

/// The slots of an index page that have a child and overlap `range`, as the
/// first LBA of each and the child.
fn child_slots_in(page: &Page, level: u8, base: u64, range: &Range<u64>) -> Vec<(u64, PageId)> {
    (0..INDEX_FANOUT)
        .map(|slot| (base + slot as u64 * slot_lbas(level), index_child_at(page, slot)))
        .filter(|&(base, child)| {
            child != NULL_PAGE && base < range.end && base + (slot_lbas(level) - 1) >= range.start
        })
        .collect()
}

/// [`child_slots_in`] with a leaf that fills several slots only once, at the
/// first of them that overlaps `range`.
fn children_in(page: &Page, level: u8, base: u64, range: &Range<u64>) -> Vec<(u64, PageId)> {
    let mut children = child_slots_in(page, level, base, range);
    children.dedup_by_key(|&mut (_, child)| child);
    children
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::DEFAULT_PAGE_CACHE_BYTES;
    use crate::page_store::PageStore;
    use crate::paged::PagedL2p;
    use crate::paged::format::L2pValue;
    use tempfile::TempDir;

    fn fresh() -> (TempDir, Arc<PageStore>, Arc<PageCache>) {
        let dir = TempDir::new().unwrap();
        let ps = Arc::new(PageStore::create(dir.path().join("p.onyx_meta")).unwrap());
        let pc = Arc::new(PageCache::new(ps.clone(), DEFAULT_PAGE_CACHE_BYTES));
        (dir, ps, pc)
    }

    fn open_tree(ps: &Arc<PageStore>, pc: &Arc<PageCache>) -> PagedL2p {
        PagedL2p::create_with_cache(ps.clone(), pc.clone(), L2pKeys::WHOLE, 1).unwrap()
    }

    fn empty_view(tree: &PagedL2p, pc: Arc<PageCache>) -> ReadView {
        ReadView::new(tree.root(), tree.root_level(), tree.keys(), ReadOverlay::default(), pc)
    }

    fn val(byte: u8) -> L2pValue {
        crate::testing::l2p_value(byte.into())
    }

    #[test]
    fn empty_view_returns_none() {
        let (_d, ps, pc) = fresh();
        let mut tree = open_tree(&ps, &pc);
        tree.flush().unwrap();
        let view = empty_view(&tree, pc);
        assert!(view.get(0).unwrap().is_none());
        assert!(view.get(99).unwrap().is_none());
    }

    /// Trees of different heights that share, differ in and lack leaves.
    #[test]
    fn for_each_not_in_reports_only_unshared_values() {
        let (_d, ps, pc) = fresh();
        // The view of a tree after flush, and the tree with that view kept
        // intact by a snapshot of every LSN so far.
        let snapshot = |mut tree: PagedL2p, lsn: u64| {
            tree.flush().unwrap();
            let view = Arc::new(empty_view(&tree, pc.clone()));
            let mut next =
                PagedL2p::open_with_cache(ps.clone(), pc.clone(), tree.root(), lsn + 1).unwrap();
            next.set_snapshot_wms((1..=lsn).collect());
            (view, next)
        };
        // One leaf only.
        let mut tree = open_tree(&ps, &pc);
        for lba in 0..4 {
            tree.insert_at_lsn(lba, val(1), 1).unwrap();
        }
        let (low, mut tree) = snapshot(tree, 1);
        // Three levels: LBA 0 unchanged, 1 rewritten, 2 deleted.
        tree.insert_at_lsn(1, val(2), 2).unwrap();
        tree.delete_at_lsn(2, 2).unwrap();
        for lba in [200, 40_000, 40_001, 9_000_000] {
            tree.insert_at_lsn(lba, val(3), 2).unwrap();
        }
        let (high, mut tree) = snapshot(tree, 2);
        assert!(high.root_level > low.root_level + 1);
        tree.insert_at_lsn(40_001, val(4), 3).unwrap();
        let (newest, _tree) = snapshot(tree, 3);

        let diff = |a: &ReadView, others: &[(&Arc<ReadView>, u64)], range: Range<u64>| {
            let others: Vec<PinView> = others
                .iter()
                .map(|&(view, from)| PinView {
                    view: view.clone(),
                    from,
                })
                .collect();
            let mut out = Vec::new();
            a.for_each_not_in(&range, &others, |lba, value| {
                out.push((lba, value.0[7]));
                Ok(())
            })
            .unwrap();
            out
        };
        let all = 0..u64::MAX;
        assert_eq!(diff(&low, &[(&high, 0)], all.clone()), [(1, 1), (2, 1)]);
        assert_eq!(
            diff(&high, &[(&low, 0)], all.clone()),
            [(1, 2), (200, 3), (40_000, 3), (40_001, 3), (9_000_000, 3)]
        );
        assert_eq!(diff(&high, &[(&newest, 0)], all.clone()), [(40_001, 3)]);
        assert_eq!(diff(&high, &[(&newest, 0), (&low, 0)], 0..40_001), []);
        assert_eq!(
            diff(&high, &[(&newest, 200)], 0..201),
            [(0, 1), (1, 2), (3, 1)],
            "the other tree does not count below LBA 200"
        );
        assert_eq!(diff(&high, &[], 3..201), [(3, 1), (200, 3)]);
    }

    #[test]
    fn view_sees_flushed_writes_via_cache() {
        let (_d, ps, pc) = fresh();
        let mut tree = open_tree(&ps, &pc);
        tree.insert_at_lsn(7u64, val(0x42), 1).unwrap();
        tree.flush().unwrap();
        let view = empty_view(&tree, pc);
        assert_eq!(view.get(7).unwrap(), Some(val(0x42)));
        assert!(view.get(8).unwrap().is_none());
    }

    #[test]
    fn view_sees_unflushed_writes_via_overlay() {
        // Apply mutates tree but never flushes — ReadView must resolve
        // the new mapping via the dirty-page overlay, not page_cache.
        let (_d, ps, pc) = fresh();
        let mut tree = open_tree(&ps, &pc);
        tree.flush().unwrap();
        tree.insert_at_lsn(123_456u64, val(0x99), 7).unwrap();
        let view = tree.snapshot_read_view();
        assert!(view.overlay_len() > 0);
        assert_eq!(view.get(123_456).unwrap(), Some(val(0x99)));
    }

    #[test]
    fn make_mut_protects_snapshot() {
        // The snapshot's overlay shares Arc<Page> with the live tree;
        // a subsequent live mutation must Arc::make_mut a fresh page
        // rather than touch the snapshot's bytes.
        let (_d, ps, pc) = fresh();
        let mut tree = open_tree(&ps, &pc);
        tree.flush().unwrap();
        tree.insert_at_lsn(5u64, val(0x11), 1).unwrap();
        let snap = tree.snapshot_read_view();
        assert_eq!(snap.get(5).unwrap(), Some(val(0x11)));

        tree.insert_at_lsn(5u64, val(0x22), 2).unwrap();
        assert_eq!(snap.get(5).unwrap(), Some(val(0x11)));

        let live = tree.snapshot_read_view();
        assert_eq!(live.get(5).unwrap(), Some(val(0x22)));
    }

    #[test]
    fn multi_get_same_leaf_uses_one_leaf_walk() {
        let (_d, ps, pc) = fresh();
        let mut tree = open_tree(&ps, &pc);
        tree.insert_at_lsn(8u64, val(0x08), 1).unwrap();
        tree.insert_at_lsn(9u64, val(0x09), 2).unwrap();
        tree.insert_at_lsn(11u64, val(0x0b), 3).unwrap();
        tree.flush().unwrap();

        let view = empty_view(&tree, pc);
        assert_eq!(
            view.multi_get(&[8, 9, 10, 11]).unwrap(),
            vec![Some(val(0x08)), Some(val(0x09)), None, Some(val(0x0b))]
        );
    }

    #[test]
    fn next_leaf_base_skips_unmapped_space() {
        let (_d, ps, pc) = fresh();
        let mut tree = open_tree(&ps, &pc);
        for lba in [5, 520, 1 << 20, (1 << 38) + 3] {
            tree.insert_at_lsn(lba, val(1), 1).unwrap();
        }
        tree.flush().unwrap();
        let view = empty_view(&tree, pc);
        for (from, want) in [
            (0, Some(0)),
            (127, Some(0)),
            (128, Some(128)),
            (512, Some(512)),
            (1024, Some(1 << 20)),
            ((1 << 20) + 512, Some(1 << 38)),
            ((1 << 38) + 512, None),
            (u64::MAX, None),
        ] {
            assert_eq!(view.next_leaf_base(from).unwrap(), want, "from {from}");
        }
    }

    #[test]
    fn a_warmed_range_walk_reads_nothing_and_nothing_else_is_warmed() {
        let (_d, ps, pc) = fresh();
        let mut tree = open_tree(&ps, &pc);
        for lba in (0..200_000).step_by(100) {
            tree.insert_at_lsn(lba, val(1), 1).unwrap();
        }
        tree.flush().unwrap();
        let cold = Arc::new(PageCache::new(ps.clone(), DEFAULT_PAGE_CACHE_BYTES));
        let view = empty_view(&tree, cold.clone());
        view.warm_range(&(50_000..60_000)).unwrap();
        let warmed = cold.stats().misses;
        // The root, two leaf parents and the leaves of 10,000 LBAs.
        assert!(warmed <= 1 + 2 + 10_000 / 128 + 2, "{warmed}");
        let mut found = 0;
        view.for_each_range(50_000..60_000, |_, _| {
            found += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!((found, cold.stats().misses), (100, warmed));
    }
}
