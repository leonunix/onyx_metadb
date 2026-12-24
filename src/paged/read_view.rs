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
use std::ops::{Bound, Range, RangeBounds};
use std::sync::{Arc, OnceLock};

use crate::cache::PageCache;
use crate::error::Result;
use crate::page::Page;
use crate::paged::PagedRangeIter;
use crate::paged::format::{
    INDEX_FANOUT, INDEX_SHIFT, L2pValue, LEAF_ENTRY_COUNT, LEAF_MASK, LEAF_SHIFT, index_child_at,
    leaf_bit_set, leaf_value_at, max_leaf_idx_at_level, page_level, slot_in_index,
};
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
#[derive(Clone)]
pub struct ReadView {
    root: PageId,
    root_level: u8,
    overlay: ReadOverlay,
    page_cache: Arc<PageCache>,
}

impl ReadView {
    pub fn new(
        root: PageId,
        root_level: u8,
        overlay: ReadOverlay,
        page_cache: Arc<PageCache>,
    ) -> Self {
        Self {
            root,
            root_level,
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

    /// Point lookup. `None` if `lba` is not mapped at this snapshot.
    pub fn get(&self, lba: u64) -> Result<Option<L2pValue>> {
        let leaf_idx = lba >> LEAF_SHIFT;
        let bit = (lba & LEAF_MASK) as usize;
        if leaf_idx > max_leaf_idx_at_level(self.root_level) {
            return Ok(None);
        }
        let mut current = self.root;
        let mut level = self.root_level;
        while level > 0 {
            let child = self.with_page(current, |page| {
                Ok(index_child_at(page, slot_in_index(leaf_idx, level)))
            })?;
            if child == NULL_PAGE {
                return Ok(None);
            }
            current = child;
            level -= 1;
        }
        self.with_page_at_level(current, 0, "read_view::get leaf", |leaf| {
            if !leaf_bit_set(leaf, bit) {
                Ok(None)
            } else {
                leaf_value_at(leaf, bit)
            }
        })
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

        struct LeafWalk {
            leaf_idx: u64,
            current: PageId,
            members: Vec<(usize, usize)>, // (out index, bit inside leaf)
        }

        let mut active: Vec<LeafWalk> = Vec::with_capacity(indices.len());
        let mut by_leaf: HashMap<u64, usize> = HashMap::with_capacity(indices.len().min(256));
        for &out_idx in indices {
            let lba = lbas[out_idx];
            let leaf_idx = lba >> LEAF_SHIFT;
            if leaf_idx > max_leaf_idx_at_level(self.root_level) {
                continue;
            }
            let bit = (lba & LEAF_MASK) as usize;
            if let Some(&pos) = by_leaf.get(&leaf_idx) {
                active[pos].members.push((out_idx, bit));
            } else {
                by_leaf.insert(leaf_idx, active.len());
                active.push(LeafWalk {
                    leaf_idx,
                    current: self.root,
                    members: vec![(out_idx, bit)],
                });
            }
        }

        let mut level = self.root_level;
        let mut next = Vec::with_capacity(active.len());
        let mut disk_pids = Vec::with_capacity(active.len());
        while level > 0 && !active.is_empty() {
            disk_pids.clear();
            disk_pids.extend(active.iter().filter_map(|walk| {
                if self.overlay.contains_key(walk.current) {
                    None
                } else {
                    Some(walk.current)
                }
            }));
            let disk_pages = self.page_cache.get_many(&disk_pids)?;
            let mut disk_iter = disk_pages.into_iter();
            next.clear();
            for mut walk in active.drain(..) {
                let slot = slot_in_index(walk.leaf_idx, level);
                let child = if let Some(page) = self.overlay.get(walk.current) {
                    expect_page_level(page, walk.current, level, "read_view::multi_get index")?;
                    index_child_at(page, slot)
                } else {
                    let page = disk_iter.next().ok_or_else(|| {
                        crate::error::MetaDbError::Corruption(
                            "paged read_view multi_get disk page iterator underflow".into(),
                        )
                    })?;
                    expect_page_level(
                        page.as_ref(),
                        walk.current,
                        level,
                        "read_view::multi_get index",
                    )?;
                    index_child_at(page.as_ref(), slot)
                };
                if child != NULL_PAGE {
                    walk.current = child;
                    next.push(walk);
                }
            }
            std::mem::swap(&mut active, &mut next);
            level -= 1;
        }

        if !active.is_empty() {
            disk_pids.clear();
            disk_pids.extend(active.iter().filter_map(|walk| {
                if self.overlay.contains_key(walk.current) {
                    None
                } else {
                    Some(walk.current)
                }
            }));
            let disk_pages = self.page_cache.get_many(&disk_pids)?;
            let mut disk_iter = disk_pages.into_iter();
            for walk in active {
                if let Some(page) = self.overlay.get(walk.current) {
                    expect_page_level(page.as_ref(), walk.current, 0, "read_view::multi_get leaf")?;
                    for (out_idx, bit) in walk.members {
                        if leaf_bit_set(page, bit) {
                            out[out_idx] = leaf_value_at(page, bit)?;
                        }
                    }
                } else {
                    let page = disk_iter.next().ok_or_else(|| {
                        crate::error::MetaDbError::Corruption(
                            "paged read_view multi_get leaf iterator underflow".into(),
                        )
                    })?;
                    expect_page_level(page.as_ref(), walk.current, 0, "read_view::multi_get leaf")?;
                    for (out_idx, bit) in walk.members {
                        if leaf_bit_set(page.as_ref(), bit) {
                            out[out_idx] = leaf_value_at(page.as_ref(), bit)?;
                        }
                    }
                }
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
        let leaf_idx = lbas[first_idx] >> LEAF_SHIFT;
        for &idx in rest {
            if (lbas[idx] >> LEAF_SHIFT) != leaf_idx {
                return Ok(false);
            }
        }
        if leaf_idx > max_leaf_idx_at_level(self.root_level) {
            return Ok(true);
        }

        let mut current = self.root;
        let mut level = self.root_level;
        while level > 0 {
            let child = self.with_page(current, |page| {
                Ok(index_child_at(page, slot_in_index(leaf_idx, level)))
            })?;
            if child == NULL_PAGE {
                return Ok(true);
            }
            current = child;
            level -= 1;
        }

        self.with_page_at_level(current, 0, "read_view::try_multi_get_same_leaf", |leaf| {
            for &idx in indices {
                let bit = (lbas[idx] & LEAF_MASK) as usize;
                if leaf_bit_set(leaf, bit) {
                    out[idx] = leaf_value_at(leaf, bit)?;
                }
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
        self.for_each_range_inner(self.root, self.root_level, 0, &range, &mut f)
    }

    fn for_each_range_inner<R, F>(
        &self,
        pid: PageId,
        level: u8,
        base_lba: u64,
        range: &R,
        f: &mut F,
    ) -> Result<()>
    where
        R: RangeBounds<u64> + ?Sized,
        F: FnMut(u64, L2pValue) -> Result<()>,
    {
        if !range_overlaps(range, base_lba, subtree_end(base_lba, level)) {
            return Ok(());
        }

        if level == 0 {
            self.with_page_at_level(pid, 0, "read_view::for_each_range leaf", |leaf| {
                for i in 0..LEAF_ENTRY_COUNT {
                    if !leaf_bit_set(leaf, i) {
                        continue;
                    }
                    let lba = base_lba + i as u64;
                    if range_contains(range, lba) {
                        if let Some(value) = leaf_value_at(leaf, i)? {
                            f(lba, value)?;
                        }
                    }
                }
                Ok(())
            })?;
            return Ok(());
        }

        let children =
            self.with_page_at_level(pid, level, "read_view::for_each_range index", |page| {
                Ok((0..INDEX_FANOUT)
                    .filter_map(|slot| {
                        let child = index_child_at(page, slot);
                        (child != NULL_PAGE).then_some((slot, child))
                    })
                    .collect::<Vec<_>>())
            })?;
        let slot_span = slot_span_for_level(level);
        for (slot, child) in children {
            let child_base = base_lba + (slot as u64) * slot_span;
            let child_end = child_base.saturating_add(slot_span - 1);
            if range_overlaps(range, child_base, child_end) {
                self.for_each_range_inner(child, level - 1, child_base, range, f)?;
            }
        }
        Ok(())
    }

    /// Base LBA of the first leaf ending at or after `from`. Index pages only;
    /// the leaf may hold no mapping (deletes leave empty leaves behind).
    pub(crate) fn next_leaf_base(&self, from: u64) -> Result<Option<u64>> {
        self.next_leaf_base_inner(self.root, self.root_level, 0, from)
    }

    fn next_leaf_base_inner(
        &self,
        pid: PageId,
        level: u8,
        base_lba: u64,
        from: u64,
    ) -> Result<Option<u64>> {
        if subtree_end(base_lba, level) < from {
            return Ok(None);
        }
        if level == 0 {
            return Ok(Some(base_lba));
        }
        let children = self.with_page_at_level(pid, level, "read_view::next_leaf_base", |page| {
            Ok(index_child_slots(page))
        })?;
        for (slot, child) in children {
            let child_base = base_lba + slot as u64 * slot_span_for_level(level);
            if let Some(found) = self.next_leaf_base_inner(child, level - 1, child_base, from)? {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    /// Load every page a walk of `range` touches into the shared cache, each
    /// level in batches, so the walk itself reads nothing.
    pub(crate) fn warm_range(&self, range: &impl RangeBounds<u64>) -> Result<()> {
        const CONTEXT: &str = "read_view::warm_range";
        let mut level = self.root_level;
        let mut nodes = vec![(0u64, self.root)];
        while level > 0 {
            let mut children = Vec::new();
            for batch in nodes.chunks(INDEX_FANOUT) {
                let pages = self.pages_at_level(batch.iter().map(|&(_, pid)| pid), level, CONTEXT)?;
                for (&(base_lba, _), page) in batch.iter().zip(&pages) {
                    children.extend(index_child_slots(page).into_iter().filter_map(
                        |(slot, child)| {
                            let base = base_lba + slot as u64 * slot_span_for_level(level);
                            range_overlaps(range, base, subtree_end(base, level - 1))
                                .then_some((base, child))
                        },
                    ));
                }
            }
            nodes = children;
            level -= 1;
        }
        for batch in nodes.chunks(INDEX_FANOUT) {
            self.pages_at_level(batch.iter().map(|&(_, pid)| pid), 0, CONTEXT)?;
        }
        Ok(())
    }

    /// Every leaf-parent page: a level-1 index page, or the root leaf of a
    /// one-leaf tree, without those entirely below `from`. The work list of a
    /// parallel full scan, see [`Self::visit_leaf_parent`]. Each index level is
    /// read in batches.
    pub(crate) fn leaf_parents(&self, from: u64) -> Result<Vec<PageId>> {
        let mut nodes = vec![(0, self.root)];
        for level in (2..=self.root_level).rev() {
            let mut children = Vec::new();
            for batch in nodes.chunks(INDEX_FANOUT) {
                let pids = batch.iter().map(|&(_, pid)| pid);
                let pages = self.pages_at_level(pids, level, "read_view::leaf_parents")?;
                for (&(base, _), page) in batch.iter().zip(&pages) {
                    children.extend(index_child_slots(page).into_iter().map(|(slot, child)| {
                        (base + slot as u64 * slot_span_for_level(level), child)
                    }));
                }
            }
            nodes = children;
            nodes.retain(|&(base, _)| subtree_end(base, level - 1) >= from);
        }
        Ok(nodes.into_iter().map(|(_, pid)| pid).collect())
    }

    /// Visit every leaf under one [`Self::leaf_parents`] entry, except those
    /// `wanted` rejects (asked once per page, `pid` included). The up to 256
    /// leaves are read as one batch, so a scan's queue depth does not depend on
    /// its thread count; they do not push the ones in use out of the cache.
    pub(crate) fn visit_leaf_parent(
        &self,
        pid: PageId,
        wanted: impl Fn(PageId) -> bool,
        f: impl Fn(&Page) -> Result<()>,
    ) -> Result<()> {
        const CONTEXT: &str = "read_view::visit_leaf_parent";
        if !wanted(pid) {
            return Ok(());
        }
        let leaves: Vec<PageId> = if self.root_level == 0 {
            vec![pid]
        } else {
            let index = self.pages_at_level([pid], 1, CONTEXT)?;
            index_child_slots(&index[0])
                .into_iter()
                .map(|(_, leaf)| leaf)
                .filter(|&leaf| wanted(leaf))
                .collect()
        };
        let leaves = self.load_pages(leaves, 0, CONTEXT, PageCache::get_many_for_scan)?;
        leaves.iter().try_for_each(|leaf| f(leaf))
    }

    /// Visit every mapping of `range` that no tree in `others` maps at the same
    /// LBA to the same value, in LBA order. Subtrees shared with one of them
    /// are skipped unread, so comparing a snapshot with what was taken or
    /// written since costs what they do not share. Each level is read in
    /// batches.
    pub(crate) fn for_each_not_in(
        &self,
        range: &Range<u64>,
        others: &[PinView],
        mut f: impl FnMut(u64, L2pValue) -> Result<()>,
    ) -> Result<()> {
        const CONTEXT: &str = "read_view::for_each_not_in";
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
                range_overlaps(range, node.base, subtree_end(node.base, level))
                    && !others
                        .iter()
                        .zip(&node.others)
                        .any(|(other, &pid)| pid == node.pid && other.from <= node.base)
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
                        for (slot, pid) in index_child_slots(page) {
                            let base = node.base + slot as u64 * slot_span_for_level(level);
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
                    'values: for slot in 0..LEAF_ENTRY_COUNT {
                        let lba = node.base + slot as u64;
                        let Some(value) = leaf_value_at(page, slot)? else {
                            continue;
                        };
                        if !range.contains(&lba) {
                            continue;
                        }
                        for (other, leaf) in others.iter().zip(&counterparts) {
                            if let Some(leaf) = leaf
                                && other.from <= lba
                                && leaf_value_at(leaf, slot)? == Some(value)
                            {
                                continue 'values;
                            }
                        }
                        f(lba, value)?;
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

    pub fn read_root_level(page_cache: &PageCache, root: PageId) -> Result<u8> {
        let page = page_cache.get(root)?;
        page_level(page.as_ref())
    }

    /// View of a root whose whole tree is on disk, such as a snapshot's.
    pub(crate) fn of_durable_root(root: PageId, page_cache: &Arc<PageCache>) -> Result<Self> {
        let level = Self::read_root_level(page_cache, root)?;
        Ok(Self::new(root, level, ReadOverlay::default(), page_cache.clone()))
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
        Ok(self.from <= lba && self.view.get(lba)?.as_ref() == Some(value))
    }
}

/// A page to visit and, per compared tree, the page in the same place
/// (`NULL_PAGE`: none).
struct ComparedNode {
    base: u64,
    pid: PageId,
    others: Vec<PageId>,
}

fn expect_page_level(
    page: &Page,
    pid: PageId,
    expected_level: u8,
    context: &'static str,
) -> Result<()> {
    let actual = page_level(page)?;
    if actual != expected_level {
        return Err(crate::error::MetaDbError::Corruption(format!(
            "{context}: page {pid} has level {actual}, expected {expected_level}"
        )));
    }
    Ok(())
}

fn index_child_slots(page: &Page) -> Vec<(usize, PageId)> {
    (0..INDEX_FANOUT)
        .map(|slot| (slot, index_child_at(page, slot)))
        .filter(|&(_, child)| child != NULL_PAGE)
        .collect()
}

fn slot_span_for_level(level: u8) -> u64 {
    debug_assert!(level > 0);
    1u64 << (LEAF_SHIFT + INDEX_SHIFT * (level as u32 - 1))
}

fn subtree_end(base_lba: u64, level: u8) -> u64 {
    let span = if level == 0 {
        LEAF_ENTRY_COUNT as u64
    } else {
        slot_span_for_level(level).saturating_mul(INDEX_FANOUT as u64)
    };
    base_lba.saturating_add(span.saturating_sub(1))
}

fn range_contains<R: RangeBounds<u64> + ?Sized>(range: &R, value: u64) -> bool {
    let start_ok = match range.start_bound() {
        Bound::Included(&start) => value >= start,
        Bound::Excluded(&start) => value > start,
        Bound::Unbounded => true,
    };
    let end_ok = match range.end_bound() {
        Bound::Included(&end) => value <= end,
        Bound::Excluded(&end) => value < end,
        Bound::Unbounded => true,
    };
    start_ok && end_ok
}

fn range_overlaps<R: RangeBounds<u64> + ?Sized>(range: &R, lo: u64, hi: u64) -> bool {
    let lo_ok = match range.end_bound() {
        Bound::Included(&end) => lo <= end,
        Bound::Excluded(&end) => lo < end,
        Bound::Unbounded => true,
    };
    let hi_ok = match range.start_bound() {
        Bound::Included(&start) => hi >= start,
        Bound::Excluded(&start) => hi > start,
        Bound::Unbounded => true,
    };
    lo_ok && hi_ok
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
        PagedL2p::create_with_cache(ps.clone(), pc.clone(), 1).unwrap()
    }

    fn empty_view(tree: &PagedL2p, pc: Arc<PageCache>) -> ReadView {
        ReadView::new(tree.root(), tree.root_level(), ReadOverlay::default(), pc)
    }

    fn val(byte: u8) -> L2pValue {
        let mut x = [byte; crate::paged::format::LEAF_VALUE_SIZE];
        // v4+ compact encoder requires unit_original_size = lba_count
        // * 4096 and u32-delta-fitting seq / birth_lsn / base_pba.
        x[0..8].copy_from_slice(&(byte as u64).to_be_bytes());
        x[13..17].copy_from_slice(&4096u32.to_be_bytes());
        x[17..19].copy_from_slice(&1u16.to_be_bytes());
        x[28..36].copy_from_slice(&(byte as u64).to_be_bytes());
        x[36..44].copy_from_slice(&(byte as u64).to_be_bytes());
        L2pValue(x)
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
        for lba in [5, 130, 1 << 20, (1 << 38) + 3] {
            tree.insert_at_lsn(lba, val(1), 1).unwrap();
        }
        tree.flush().unwrap();
        let view = empty_view(&tree, pc);
        for (from, want) in [
            (0, Some(0)),
            (127, Some(0)),
            (128, Some(128)),
            (256, Some(1 << 20)),
            ((1 << 20) + 128, Some(1 << 38)),
            ((1 << 38) + 128, None),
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
