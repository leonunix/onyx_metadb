//! The reference counts of one shard on disk.
//!
//! The blocks a shard is responsible for ([`RcKeys`]) are numbered without
//! gaps, and a flat table in memory says for each 512 of them ("slot") which
//! page has their counts. Up to 32 slots share a page, see
//! [`super::page`] and [`crate::places`]. Slots that never had a count have no
//! page. The table is kept on disk as a [`crate::page_map::PageMap`], whose root
//! is the shard's entry in `manifest.refcount_shard_roots`.
//!
//! # Crash model: COW, published with the manifest
//!
//! No page is ever rewritten. A fold puts the counts it changes into new pages
//! and points the table at them; [`PagedRefcountArray::build_map`] writes the
//! changed map nodes into new pages too. The caller writes all of them, records
//! the new root in the manifest, and after the manifest is durable calls
//! [`PagedRefcountArray::published`], which releases the pages that root no
//! longer references. A crash anywhere recovers the ledger exactly as the last
//! published manifest names it, in step with the L2P and dedup state of the
//! same checkpoint. Until then, a fold can be taken back
//! ([`PagedRefcountArray::revert`]): the pages it replaced are intact.
//!
//! # Concurrency
//!
//! The table is behind one mutex, which readers take briefly; no page IO
//! happens under it. Folds must not overlap (the shard's `fold_build`).

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;

use super::delta::Pending;
use super::group::{Group, HOLE};
use super::page::{Counts, GROUP_PBAS, GROUP_SLOTS, RcKeys, SLOT_PBAS, VERSION};
use crate::cache::PageCache;
use crate::error::{MetaDbError, Result};
use crate::page::Page;
use crate::page_map::{PageMap, PageMapCheckpoint, PageMapKind};
use crate::page_store::{IoLaneClass, PageStore};
use crate::places::{Place, pages_of};
use crate::types::{Lsn, PageId, Pba};

/// Groups whose pages a fold reads at a time. A checkpoint can touch all pages
/// there are: the ones it replaces must not all be in memory at once.
pub(super) const FOLD_BATCH_GROUPS: usize = 4096;

pub struct PagedRefcountArray {
    page_store: Arc<PageStore>,
    page_cache: Arc<PageCache>,
    keys: RcKeys,
    inner: Mutex<Inner>,
    allocated_data_pages: AtomicUsize,
}

/// A page and the slots it covers, in the shard's numbering.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PageAt {
    pub(super) pid: PageId,
    pub(super) first: usize,
    pub(super) slots: usize,
}

/// What a fold did to the table.
#[derive(Default)]
pub(super) struct FoldedPages {
    pub(super) new: Vec<PageAt>,
    /// The pages that `new` replaces.
    pub(super) old: Vec<PageAt>,
}

impl FoldedPages {
    pub(super) fn append(&mut self, mut other: Self) {
        self.new.append(&mut other.new);
        self.old.append(&mut other.old);
    }
}

/// The pages of a fold that are not on disk yet.
#[derive(Default)]
pub struct StagedDeltas {
    pub(super) at: FoldedPages,
    /// Contents of `at.new`.
    pub(super) sealed: Vec<Arc<Page>>,
    /// The highest LSN in them.
    pub(super) max_lsn: Lsn,
}

impl StagedDeltas {
    pub fn is_empty(&self) -> bool {
        self.sealed.is_empty()
    }

    pub fn len(&self) -> usize {
        self.sealed.len()
    }

    /// The pages, for a caller that writes them together with others.
    pub fn append_sealed_pages(&self, out: &mut Vec<(PageId, Arc<Page>)>) {
        out.extend(self.at.new.iter().map(|at| at.pid).zip(self.sealed.iter().cloned()));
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

struct Inner {
    /// The page of each slot, [`HOLE`] if there is none. As long as the highest
    /// slot that ever had one.
    table: Vec<PageId>,
    /// Layout of `table` as last built ([`PagedRefcountArray::build_map`]).
    map: PageMap,
    /// Slots whose page changed since `map` was built: the first and the last
    /// of each page. That is enough, a page is smaller than a map node.
    dirty: Vec<usize>,
    /// Pids replaced since the last map build. Still reachable from the
    /// published state; they move to the next built map's release list.
    superseded: Vec<PageId>,
    /// Built maps awaiting publication, oldest first.
    pending_publish: Vec<PendingPublish>,
    /// Pages in the table that are not on disk yet.
    ///
    /// The page cache may drop a page at any time, and commits read counts
    /// while a checkpoint is under way. Without this they would find an
    /// unwritten page on disk. Every page is looked up here first.
    ///
    /// An entry appears under the lock that puts its pid into the table. It is
    /// removed by `clear_staged` once the page is written, or by `revert`,
    /// before the pid is freed: whoever gets the pid next must not find it.
    staged_overlay: HashMap<PageId, Arc<Page>>,
}

impl Inner {
    fn page_at(&self, slot: usize) -> PageId {
        self.table.get(slot).copied().unwrap_or(HOLE)
    }

    fn group(&self, group: usize) -> [PageId; GROUP_SLOTS] {
        std::array::from_fn(|slot| self.page_at(group * GROUP_SLOTS + slot))
    }

    fn set(&mut self, at: PageAt, pid: PageId) {
        let end = at.first + at.slots;
        if self.table.len() < end {
            self.table.resize(end, HOLE);
        }
        self.table[at.first..end].fill(pid);
        self.dirty.extend([at.first, end - 1]);
    }
}

/// The deltas of a fold that belong to one group.
struct GroupDeltas<'a> {
    group: usize,
    deltas: &'a [(Pba, Pending)],
    pids: [PageId; GROUP_SLOTS],
    /// The pages with a count that changes; the content if it is not on disk.
    pages: Vec<(Place, PageId, Option<Arc<Page>>)>,
}

fn read_table(
    page_store: &PageStore,
    keys: RcKeys,
    root: PageId,
) -> Result<(PageMap, Vec<PageId>)> {
    let (map, table, about) = PageMap::open(page_store, root, PageMapKind::Refcount)?;
    if about != about_table(keys) {
        return Err(MetaDbError::Corruption(format!(
            "refcount shard {keys:?} at page {root} is in another format or that of another \
             shard: {about:?}"
        )));
    }
    Ok((map, table))
}

/// Tell every page of the shard with this root, and check that each one is what
/// the table says it is.
pub(crate) fn walk_pages(
    page_store: &PageStore,
    keys: RcKeys,
    root: PageId,
    mut each: impl FnMut(PageId),
) -> Result<()> {
    let (map, table) = read_table(page_store, keys, root)?;
    map.referenced_pids().into_iter().for_each(&mut each);
    let mut counts = vec![0; GROUP_PBAS];
    for (place, pid) in pages_of(&table, HOLE) {
        each(pid);
        let page = page_store.read_page(pid)?;
        let page = Counts::of(&page, pid)?;
        if page.slots() != place.range() {
            return Err(MetaDbError::Corruption(format!(
                "refcount page {pid} is in the table for slots {:?} but has {:?}",
                place.range(),
                page.slots(),
            )));
        }
        page.read_into(&mut counts[..place.slots * SLOT_PBAS])?;
    }
    Ok(())
}

impl PagedRefcountArray {
    /// Create a fresh shard backing store and write its (empty) page map.
    /// The returned `meta_page_id()` must be recorded in the manifest.
    pub fn create(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        keys: RcKeys,
    ) -> Result<Self> {
        let map = PageMap::empty(PageMapKind::Refcount);
        let me = Self::with_table(page_store, page_cache, keys, Vec::new(), map);
        // Fresh pids: nothing published references this shard yet.
        me.write_map_now()?;
        Ok(me)
    }

    fn with_table(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        keys: RcKeys,
        table: Vec<PageId>,
        map: PageMap,
    ) -> Self {
        let allocated_data_pages = pages_of(&table, HOLE).count();
        Self {
            page_store,
            page_cache,
            keys,
            inner: Mutex::new(Inner {
                table,
                map,
                dirty: Vec::new(),
                superseded: Vec::new(),
                pending_publish: Vec::new(),
                staged_overlay: HashMap::new(),
            }),
            allocated_data_pages: AtomicUsize::new(allocated_data_pages),
        }
    }

    /// Open an existing shard at its manifest root.
    pub fn open(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        keys: RcKeys,
        meta_page_id: PageId,
    ) -> Result<Self> {
        let (map, table) = read_table(&page_store, keys, meta_page_id)?;
        Ok(Self::with_table(page_store, page_cache, keys, table, map))
    }

    /// Root of the shard's in-memory page map — the value the next manifest
    /// commit records.
    pub fn meta_page_id(&self) -> PageId {
        self.inner.lock().map.root()
    }

    /// Build the page-map checkpoint for every table change since the last
    /// build. `None` when the map is unchanged. Nothing is installed: the
    /// caller writes [`RcMapCheckpoint::sealed`], then [`Self::install_map`]s it.
    pub fn build_map(&self) -> Result<Option<RcMapCheckpoint>> {
        let (map, table, dirty) = {
            let inner = self.inner.lock();
            if inner.dirty.is_empty() && inner.map.root() != crate::types::NULL_PAGE {
                return Ok(None);
            }
            (inner.map.clone(), inner.table.clone(), inner.dirty.clone())
        };
        let about = about_table(self.keys);
        let map = map.checkpoint(&self.page_store, &about, &table, &dirty, 0)?;
        Ok(Some(RcMapCheckpoint { map, dirty_len: dirty.len() }))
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
        inner.pending_publish.push(PendingPublish { root, superseded });
        inner.map = map.into_next();
        let dirty_len = dirty_len.min(inner.dirty.len());
        inner.dirty.drain(..dirty_len);
    }

    /// Discard a built map checkpoint that will not be installed.
    pub fn abort_map(&self, ckpt: RcMapCheckpoint) {
        self.free_unwritten(&ckpt.map.fresh_pids());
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
        if let Err(err) = self.page_store.free_many(pids, generation) {
            tracing::warn!(
                pages = pids.len(),
                error = %err,
                "refcount array: failed to free pages (leak only)"
            );
        }
    }

    fn free_unwritten(&self, pids: &[PageId]) {
        self.free_released(pids, 0);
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
        let pids: Vec<PageId> = {
            let inner = self.inner.lock();
            pages_of(&inner.table, HOLE).map(|(_, pid)| pid).collect()
        };
        for chunk in pids.chunks(READ_BATCH_PAGES) {
            self.page_cache.get_many(chunk)?;
        }
        Ok(pids.len() as u64)
    }

    /// `pba` in the shard's numbering.
    fn local(&self, pba: Pba) -> Result<u64> {
        self.keys.local(pba).ok_or_else(|| {
            MetaDbError::InvalidArgument(format!("block {pba} is not in refcount shard {:?}", self.keys))
        })
    }

    /// The count of one block.
    pub fn get(&self, pba: Pba) -> Result<u32> {
        self.get_with_page_lsn(pba).map(|(count, _)| count)
    }

    /// The count of one block and the LSN of the page it is from (0 if there is
    /// no page). Sampling both from one resolved page is required by
    /// commit-side staging: a separate `get` + `page_lsn` could straddle a
    /// checkpoint publish and make replay-skip decisions from a torn view.
    pub(crate) fn get_with_page_lsn(&self, pba: Pba) -> Result<(u32, Lsn)> {
        let local = self.local(pba)?;
        let (pid, staged) = {
            let inner = self.inner.lock();
            let pid = inner.page_at(slot_of(local));
            (pid, inner.staged_overlay.get(&pid).cloned())
        };
        if pid == HOLE {
            return Ok((0, 0));
        }
        let page = match staged {
            Some(page) => {
                super::note_staged_overlay_hit();
                page
            }
            None => self.page_cache.get(pid)?,
        };
        let counts = Counts::of(&page, pid)?;
        Ok((counts.get(local)?, counts.lsn()))
    }

    /// [`Self::get_with_page_lsn`] for many blocks, in their order.
    pub(crate) fn get_many_with_page_lsn(&self, pbas: &[Pba]) -> Result<Vec<(u32, Lsn)>> {
        if pbas.is_sorted() {
            return self.get_many_sorted_with_page_lsn(pbas);
        }
        let mut order: Vec<usize> = (0..pbas.len()).collect();
        order.sort_unstable_by_key(|&i| pbas[i]);
        let sorted: Vec<Pba> = order.iter().map(|&i| pbas[i]).collect();
        let mut out = vec![(0, 0); pbas.len()];
        for (i, found) in order.into_iter().zip(self.get_many_sorted_with_page_lsn(&sorted)?) {
            out[i] = found;
        }
        Ok(out)
    }

    /// Hot path of commit-side staging, for blocks in ascending order: each page
    /// is looked up once, and pages in the cache are used where they are.
    pub(crate) fn get_many_sorted_with_page_lsn(&self, pbas: &[Pba]) -> Result<Vec<(u32, Lsn)>> {
        debug_assert!(pbas.is_sorted());
        let mut locals = Vec::with_capacity(pbas.len());
        let mut group = None;
        for &pba in pbas {
            let base = match group {
                Some((number, base)) if number == pba / RcKeys::GROUP => base,
                _ => self.local(pba - pba % RcKeys::GROUP)?,
            };
            group = Some((pba / RcKeys::GROUP, base));
            locals.push(base + pba % RcKeys::GROUP);
        }

        let mut out = vec![(0, 0); pbas.len()];
        let read = |page: &Page, pid, blocks: Range<usize>, out: &mut [(u32, Lsn)]| -> Result<()> {
            let counts = Counts::of(page, pid)?;
            for (&local, out) in locals[blocks.clone()].iter().zip(&mut out[blocks]) {
                *out = (counts.get(local)?, counts.lsn());
            }
            Ok(())
        };
        let mut on_disk: Vec<(PageId, Range<usize>)> = Vec::new();
        {
            let inner = self.inner.lock();
            let mut start = 0;
            while start < locals.len() {
                let pid = inner.page_at(slot_of(locals[start]));
                let same = |&&local: &&u64| inner.page_at(slot_of(local)) == pid;
                let blocks = start..start + locals[start..].iter().take_while(same).count();
                start = blocks.end;
                if pid == HOLE {
                    continue;
                }
                match inner.staged_overlay.get(&pid) {
                    Some(page) => {
                        blocks.clone().for_each(|_| super::note_staged_overlay_hit());
                        read(page, pid, blocks, &mut out)?;
                    }
                    None => on_disk.push((pid, blocks)),
                }
            }
        }
        let requests: Vec<(PageId, usize)> =
            on_disk.iter().map(|(pid, blocks)| (*pid, blocks.len())).collect();
        self.page_cache.visit_many_weighted(&requests, |request, page| {
            let (pid, blocks) = &on_disk[request];
            read(page, *pid, blocks.clone(), &mut out)
        })?;
        Ok(out)
    }

    /// The LSN of the page that has the count of `pba`, 0 if there is none
    /// (replay must then apply unconditionally).
    pub fn page_lsn(&self, pba: Pba) -> Result<Lsn> {
        self.get_with_page_lsn(pba).map(|(_, lsn)| lsn)
    }

    /// Fold `deltas` and write the pages. The caller must then build, write and
    /// publish the page map ([`Self::build_map`]).
    pub fn apply_deltas(&self, mut deltas: Vec<(Pba, Pending)>) -> Result<()> {
        let staged = self.stage_deltas(&mut deltas, false)?;
        self.write_staged_pages(&staged)
    }

    /// Fold `deltas` in memory: [`Self::build_staged_deltas`] and publish.
    pub(crate) fn stage_deltas(
        &self,
        deltas: &mut [(Pba, Pending)],
        force: bool,
    ) -> Result<StagedDeltas> {
        let staged = self.build_staged_deltas(deltas, force)?;
        self.publish_staged_deltas(&staged);
        self.seed_staged_deltas(&staged);
        Ok(staged)
    }

    /// The fold's expensive half: read the pages, apply the deltas, encode the
    /// new ones. Changes nothing but the order of `deltas`; the new counts
    /// become visible with [`Self::publish_staged_deltas`]. Must not overlap
    /// with another fold, the pages are a function of the ones read here.
    ///
    /// `force` applies deltas even if their page has their LSN already, see
    /// [`Group::apply`].
    pub(crate) fn build_staged_deltas(
        &self,
        deltas: &mut [(Pba, Pending)],
        force: bool,
    ) -> Result<StagedDeltas> {
        // There can be several for a block, from different BFGs. Their order
        // matters, a count does not go below 0.
        deltas.sort_by_key(|(pba, pending)| (*pba, pending.last_lsn));
        let mut old = Vec::new();
        let mut new: Vec<(PageAt, Page)> = Vec::new();
        let mut group = Group::default();
        let mut groups = deltas.chunk_by(|a, b| a.0 / RcKeys::GROUP == b.0 / RcKeys::GROUP);
        loop {
            let batch: Vec<_> = groups.by_ref().take(FOLD_BATCH_GROUPS).collect();
            if batch.is_empty() {
                break;
            }
            for of_group in self.read_groups(batch)? {
                let base = of_group.group * GROUP_SLOTS;
                let at = |place: Place, pid| PageAt {
                    pid,
                    first: base + place.first,
                    slots: place.slots,
                };
                group.reset(&of_group.pids);
                for (place, pid, page) in &of_group.pages {
                    let page = page.as_ref().expect("read_groups got all of them");
                    let counts = Counts::of(page, *pid)?;
                    let at = at(*place, *pid);
                    if counts.slots() != (at.first..at.first + at.slots) {
                        return Err(MetaDbError::Corruption(format!(
                            "page {pid} has the reference counts of slots {:?}, not {at:?}",
                            counts.slots(),
                        )));
                    }
                    group.read(*place, &counts)?;
                }
                for &(pba, pending) in of_group.deltas {
                    group.apply((pba % RcKeys::GROUP) as usize, pending, force)?;
                }
                let pages = group.lay_out(base, &of_group.pids)?;
                if !pages.is_empty() {
                    old.extend(of_group.pages.iter().map(|&(place, pid, _)| at(place, pid)));
                    new.extend(pages.into_iter().map(|(place, page)| (at(place, HOLE), page)));
                }
            }
        }
        if new.is_empty() {
            return Ok(StagedDeltas::default());
        }

        // All at once: they are written together.
        let mut pids = self.page_store.allocate_batch(new.len())?;
        let mut max_lsn = 0;
        let (new, sealed) = new
            .into_iter()
            .map(|(at, mut page)| {
                max_lsn = max_lsn.max(page.generation());
                let pid = pids.pop().expect("one per page");
                page.seal_at(pid, self.page_store.seal_epoch());
                (PageAt { pid, ..at }, Arc::new(page))
            })
            .unzip();
        Ok(StagedDeltas { at: FoldedPages { new, old }, sealed, max_lsn })
    }

    /// Get all pages that the deltas in `batch`, one slice per group, change.
    fn read_groups<'a>(&self, batch: Vec<&'a [(Pba, Pending)]>) -> Result<Vec<GroupDeltas<'a>>> {
        let mut groups = Vec::with_capacity(batch.len());
        let mut missing = Vec::new();
        {
            let inner = self.inner.lock();
            for deltas in batch {
                let group = slot_of(self.local(deltas[0].0)?) / GROUP_SLOTS;
                let pids = inner.group(group);
                let mut touched = [false; GROUP_SLOTS];
                for (pba, _) in deltas {
                    touched[slot_of(pba % RcKeys::GROUP)] = true;
                }
                let pages: Vec<_> = pages_of(&pids, HOLE)
                    .filter(|(place, _)| touched[place.range()].contains(&true))
                    .map(|(place, pid)| (place, pid, inner.staged_overlay.get(&pid).cloned()))
                    .collect();
                missing.extend(pages.iter().filter(|p| p.2.is_none()).map(|p| p.1));
                groups.push(GroupDeltas { group, deltas, pids, pages });
            }
        }
        let mut read = self.page_cache.get_many(&missing)?.into_iter();
        for (_, _, page) in groups.iter_mut().flat_map(|group| &mut group.pages) {
            if page.is_none() {
                *page = read.next();
            }
        }
        Ok(groups)
    }

    /// Make built pages the array's content: from here on, readers see the new
    /// counts. `clear_staged` drops the overlay entries once they are on disk.
    pub(crate) fn publish_staged_deltas(&self, staged: &StagedDeltas) {
        let mut inner = self.inner.lock();
        for (at, page) in staged.at.new.iter().zip(&staged.sealed) {
            inner.staged_overlay.insert(at.pid, page.clone());
            inner.set(*at, at.pid);
        }
        inner.superseded.extend(staged.at.old.iter().map(|at| at.pid));
        self.allocated_data_pages.fetch_add(staged.at.new.len(), Ordering::Relaxed);
        self.allocated_data_pages.fetch_sub(staged.at.old.len(), Ordering::Relaxed);
    }

    /// Seed the shared LRU with published pages, for the reads after they leave
    /// the overlay. May run after the fold lock is released.
    pub(crate) fn seed_staged_deltas(&self, staged: &StagedDeltas) {
        for (at, page) in staged.at.new.iter().zip(&staged.sealed) {
            self.page_cache.replace_or_insert(at.pid, page.clone());
        }
    }

    /// Drop built pages that were not published.
    pub(super) fn discard_staged_deltas(&self, staged: &StagedDeltas) {
        self.free_unwritten(&staged.at.new.iter().map(|at| at.pid).collect::<Vec<_>>());
    }

    /// Take back a published fold, the last one there was: the pages it
    /// replaced are intact. Only while no map with it is installed.
    pub(super) fn revert(&self, fold: &FoldedPages) {
        {
            let mut inner = self.inner.lock();
            let back: HashSet<PageId> = fold.old.iter().map(|at| at.pid).collect();
            inner.superseded.retain(|pid| !back.contains(pid));
            for at in &fold.new {
                debug_assert_eq!(inner.page_at(at.first), at.pid, "another fold came after");
                // Before the pid is freed: see `staged_overlay`.
                inner.staged_overlay.remove(&at.pid);
                inner.set(*at, HOLE);
            }
            for at in &fold.old {
                inner.set(*at, at.pid);
            }
            self.allocated_data_pages.fetch_add(fold.old.len(), Ordering::Relaxed);
            self.allocated_data_pages.fetch_sub(fold.new.len(), Ordering::Relaxed);
        }
        self.free_unwritten(&fold.new.iter().map(|at| at.pid).collect::<Vec<_>>());
    }

    /// Write the pages of a fold and drop them from the overlay. For callers
    /// that do not write them together with others.
    pub fn write_staged_pages(&self, staged: &StagedDeltas) -> Result<()> {
        self.write_staged_page_runs(staged)?;
        self.clear_staged(staged);
        Ok(())
    }

    /// Write the pages of a fold through the refcount IO lane. The caller clears
    /// the overlay only after this returns: an Ok means every write CQE has
    /// completed, so cache eviction can safely fall through to the
    /// newly-written disk bytes even though the checkpoint-wide sync is
    /// intentionally deferred.
    pub(super) fn write_staged_page_runs(&self, staged: &StagedDeltas) -> Result<()> {
        let mut pages = Vec::with_capacity(staged.len());
        staged.append_sealed_pages(&mut pages);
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
        if pages.is_empty() {
            return Ok(Vec::new());
        }
        let mut pids = self.page_store.allocate_batch(pages.len())?;
        pids.reverse();
        let epoch = self.page_store.seal_epoch();
        let sealed = pids
            .iter()
            .zip(pages)
            .map(|(&pid, mut page)| {
                Arc::make_mut(&mut page).seal_at(pid, epoch);
                (pid, page)
            })
            .collect();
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
    /// offline verify; a spurious double-free is not).
    pub(super) fn free_segment_pages(&self, pids: &[PageId]) {
        self.free_unwritten(pids);
    }

    /// Drop the overlay entries of `staged` — call ONLY once its pages are
    /// written.
    pub fn clear_staged(&self, staged: &StagedDeltas) {
        let mut inner = self.inner.lock();
        for at in &staged.at.new {
            inner.staged_overlay.remove(&at.pid);
        }
    }

    /// Read every page id owned by the durable array rooted at `meta_page_id`:
    /// the page map and all data pages. Device open uses this to reconcile a
    /// persisted free bitmap against the published state.
    pub(crate) fn referenced_page_ids(
        page_store: &PageStore,
        meta_page_id: PageId,
    ) -> Result<Vec<PageId>> {
        let (map, table, _) = PageMap::open(page_store, meta_page_id, PageMapKind::Refcount)?;
        let mut pids = map.referenced_pids();
        pids.extend(pages_of(&table, HOLE).map(|(_, pid)| pid));
        Ok(pids)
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
    /// database writes maps with its checkpoint batch).
    #[cfg(test)]
    pub fn flush_meta(&self) -> Result<()> {
        self.write_map_now()
    }

    /// Every block with a count above 0, in ascending order. The caller must
    /// have folded all deltas if it wants a consistent view.
    pub fn iter_live(&self) -> Result<Vec<(Pba, u32)>> {
        let mut out = Vec::new();
        for batch in 0..self.batches() {
            self.visit_batch(batch, &mut |pba, count| out.push((pba, count)))?;
        }
        Ok(out)
    }

    /// Visit what [`Self::iter_live`] returns on up to `threads` threads, in no
    /// order and without materialising it. For a quiescent array.
    pub(crate) fn for_each_live_parallel(
        &self,
        threads: usize,
        visit: impl Fn(Pba, u32) + Sync,
    ) -> Result<()> {
        crate::par::for_each_index(threads, self.batches(), |batch| {
            self.visit_batch(batch, &mut |pba, count| visit(pba, count))
        })
    }

    fn batches(&self) -> usize {
        self.inner.lock().table.len().div_ceil(VISIT_SLOTS)
    }

    fn visit_batch(&self, batch: usize, visit: &mut impl FnMut(Pba, u32)) -> Result<()> {
        let from = batch * VISIT_SLOTS;
        let pages: Vec<(Place, PageId, Option<Arc<Page>>)> = {
            let inner = self.inner.lock();
            let to = inner.table.len().min(from + VISIT_SLOTS);
            pages_of(&inner.table[from..to], HOLE)
                .map(|(place, pid)| (place, pid, inner.staged_overlay.get(&pid).cloned()))
                .collect()
        };
        let on_disk: Vec<PageId> = pages.iter().filter(|p| p.2.is_none()).map(|p| p.1).collect();
        let mut read = self.page_cache.get_many(&on_disk)?.into_iter();
        let mut counts = vec![0; GROUP_PBAS];
        for (place, pid, staged) in pages {
            let page = staged.or_else(|| read.next()).expect("one page per id");
            let counts = &mut counts[..place.slots * SLOT_PBAS];
            Counts::of(&page, pid)?.read_into(counts)?;
            let base = ((from + place.first) * SLOT_PBAS) as u64;
            for (i, &count) in counts.iter().enumerate().filter(|(_, count)| **count > 0) {
                visit(self.keys.global(base + i as u64), count);
            }
        }
        Ok(())
    }

    /// Every PBA this array holds a count for is below this one.
    pub(crate) fn pba_end(&self) -> Pba {
        let blocks = (self.inner.lock().table.len() * SLOT_PBAS) as u64;
        if blocks == 0 { 0 } else { self.keys.global(blocks - 1) + 1 }
    }

    /// Number of data pages in the table.
    pub fn allocated_data_pages(&self) -> usize {
        self.allocated_data_pages.load(Ordering::Relaxed)
    }
}

/// Slots visited at a time, whole groups.
const VISIT_SLOTS: usize = 128 * GROUP_SLOTS;

#[inline]
fn slot_of(local: u64) -> usize {
    local as usize / SLOT_PBAS
}

/// What the page map's root says about the table, so that it is not mistaken for
/// another shard's or read in another format.
fn about_table(keys: RcKeys) -> [u8; 9] {
    let mut about = [VERSION; 9];
    about[1..5].copy_from_slice(&(keys.shard() as u32).to_le_bytes());
    about[5..].copy_from_slice(&(keys.shards() as u32).to_le_bytes());
    about
}

#[cfg(test)]
mod tests;
