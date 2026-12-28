//! Reading everything a manifest leads to, many pages at a time: a large store
//! has tens of millions, and one at a time takes hours.

use std::collections::HashMap;

use parking_lot::Mutex;

use super::*;
use crate::page::Page;
use crate::paged::format::{expect_leaf_at, index_children, page_level};
use crate::paged::invariants::check_leaf;

const THREADS: usize = 64;
const BATCH: usize = 256;

/// The pages of the L2P trees at `roots`, all of them checked: levels, child
/// counts, and that each leaf is linked from the slots it is over.
pub(super) fn l2p_pages(page_store: &PageStore, roots: &[PageId]) -> Result<PageSet> {
    let mut pages = PageSet::default();
    // Index pages with the level they must have; any will do for a root.
    let mut nodes: Vec<(PageId, Option<u8>)> = Vec::new();
    for &root in roots {
        if root != NULL_PAGE && pages.insert(root) {
            nodes.push((root, None));
        }
    }
    let found = Mutex::new(Found { pages, ..Found::default() });
    while !nodes.is_empty() {
        let batches: Vec<_> = nodes.chunks(BATCH / 4).collect();
        crate::par::for_each_index(THREADS, batches.len(), |i| {
            let pids: Vec<PageId> = batches[i].iter().map(|&(pid, _)| pid).collect();
            let (mut leaves, mut below) = (Vec::new(), Vec::new());
            let mut levels = Vec::with_capacity(pids.len());
            for (&(pid, level), page) in batches[i].iter().zip(page_store.read_pages(&pids)?) {
                let is = page_level(&page)?;
                let children: Vec<_> = index_children(&page).collect();
                let linked: usize = children.iter().map(|(slots, _)| slots.len()).sum();
                if is == 0 || level.is_some_and(|level| level != is) || linked != page.key_count() as usize {
                    return Err(MetaDbError::Corruption(format!(
                        "paged index {pid} of level {is}, expected {level:?}, has {linked} children, \
                         its header says {}",
                        page.key_count(),
                    )));
                }
                levels.push((pid, is));
                match is {
                    1 => leaves.extend(children),
                    _ => below.extend(children.into_iter().map(|(_, child)| (child, is - 1))),
                }
            }
            for leaves in leaves.chunks(BATCH) {
                let pids: Vec<PageId> = leaves.iter().map(|&(_, pid)| pid).collect();
                for ((slots, pid), page) in leaves.iter().zip(page_store.read_pages(&pids)?) {
                    expect_leaf_at(&page, *pid, slots)?;
                    check_leaf(&page, *pid)?;
                }
            }
            let mut found = found.lock();
            let Found { pages, next, levels: known, again } = &mut *found;
            pages.extend(leaves.into_iter().map(|(_, pid)| pid));
            known.extend(levels);
            for (pid, level) in below {
                match pages.insert(pid) {
                    true => next.push((pid, Some(level))),
                    false => again.push((pid, level)),
                }
            }
            Ok(())
        })?;
        nodes = std::mem::take(&mut found.lock().next);
    }
    // A page that several trees have is read once, but it has to be right for each: one that
    // was freed too early and is in use for something else is right for one of them only.
    let found = found.into_inner();
    for (pid, level) in found.again {
        let is = found.levels.get(&pid);
        if is != Some(&level) {
            return Err(MetaDbError::Corruption(format!(
                "paged index {pid} is linked as one of level {level}, and is of level {is:?} (none: \
                 a leaf) for another tree"
            )));
        }
    }
    Ok(found.pages)
}

#[derive(Default)]
struct Found {
    pages: PageSet,
    /// Index pages to be read, with their level by where they are linked.
    next: Vec<(PageId, Option<u8>)>,
    /// Of the index pages that were read, by what is in them.
    levels: HashMap<PageId, u8>,
    /// Links to index pages that were found before.
    again: Vec<(PageId, u8)>,
}

/// The pages of the dedup table at `meta_pid`.
pub(super) fn dedup_pages(page_store: &PageStore, meta_pid: PageId) -> Result<PageSet> {
    let (table, map_pages) = crate::page_map::load_table_any_format(
        page_store,
        meta_pid,
        crate::page_map::PageMapKind::Cuckoo,
        PageType::CuckooData,
        0xFFFF,
        24, // legacy chain head_extra: bucket_count + seed1 + seed2
    )?;
    // 0 is a page with no entry yet.
    let data: Vec<PageId> = table.into_iter().filter(|&pid| pid != 0 && pid != NULL_PAGE).collect();
    let batches: Vec<_> = data.chunks(BATCH).collect();
    crate::par::for_each_index(THREADS, batches.len(), |i| {
        for (pid, page) in batches[i].iter().zip(page_store.read_pages(batches[i])?) {
            let is = page.header()?.page_type;
            if is != PageType::CuckooData {
                return Err(MetaDbError::Corruption(format!(
                    "cuckoo data page {pid} has wrong type {is:?}"
                )));
            }
        }
        Ok(())
    })?;
    Ok(map_pages.into_iter().chain(data).collect())
}

/// What reading every page that may be in use shows.
#[derive(Default)]
pub(super) struct Scan {
    pub(super) read: u64,
    /// Whole, and not marked as free.
    pub(super) good: PageSet,
    /// Free by what is in them, though not listed.
    pub(super) free: PageSet,
    /// By page.
    pub(super) issues: Vec<(PageId, String)>,
}

/// Read every page below `high_water` but the `free` ones: what is in those does
/// not matter. `reserve` pages need not be whole.
pub(super) fn scan_pages(
    page_store: &PageStore,
    high_water: PageId,
    free: &PageSet,
    reserve: &HashSet<PageId>,
) -> Result<Scan> {
    const SPAN: PageId = 4096;
    let all = Mutex::new(Scan::default());
    let spans = high_water.div_ceil(SPAN) as usize;
    crate::par::for_each_index(THREADS, spans, |i| {
        let start = i as PageId * SPAN;
        let pids: Vec<PageId> = (start.max(FIRST_DATA_PAGE)..(start + SPAN).min(high_water))
            .filter(|&pid| !free.contains(pid))
            .collect();
        for pids in pids.chunks(BATCH) {
            let mut scan = Scan { read: pids.len() as u64, ..Scan::default() };
            match page_store.read_pages(pids) {
                Ok(pages) => {
                    for (&pid, page) in pids.iter().zip(&pages) {
                        scan.sort(pid, page);
                    }
                }
                // One of them is not whole, or was never written.
                Err(_) => {
                    for &pid in pids {
                        scan.look_at(page_store, pid, reserve);
                    }
                }
            }
            let mut all = all.lock();
            all.read += scan.read;
            all.good.union_with(&scan.good);
            all.free.union_with(&scan.free);
            all.issues.append(&mut scan.issues);
        }
        Ok(())
    })?;
    let mut all = all.into_inner();
    all.issues.sort();
    Ok(all)
}

impl Scan {
    fn look_at(&mut self, page_store: &PageStore, pid: PageId, reserve: &HashSet<PageId>) {
        match page_store.read_page_of_any_copy(pid) {
            Err(err) => self.issues.push((pid, format!("page {pid} unreadable: {err}"))),
            Ok(page) if page.bytes().iter().all(|b| *b == 0) => {
                self.free.insert(pid);
            }
            Ok(page) => match page.verify(pid) {
                Ok(()) => self.sort(pid, &page),
                Err(_) if reserve.contains(&pid) => {}
                Err(err) => self.issues.push((pid, format!("page {pid} failed verify: {err}"))),
            },
        }
    }

    fn sort(&mut self, pid: PageId, page: &Page) {
        match page.header() {
            Ok(header) if header.page_type == PageType::Free => {
                self.free.insert(pid);
            }
            Ok(_) => {
                self.good.insert(pid);
            }
            Err(err) => self.issues.push((pid, format!("page {pid} header decode failed: {err}"))),
        }
    }
}

/// The types of those of `pids` that say one.
pub(super) fn types_of(page_store: &PageStore, pids: &[PageId]) -> Vec<(PageId, PageType)> {
    let types = Mutex::new(Vec::new());
    let batches: Vec<_> = pids.chunks(BATCH).collect();
    let read = crate::par::for_each_index(THREADS, batches.len(), |i| {
        let of = |pid| page_store.read_page_of_any_copy(pid).and_then(|page| page.header());
        let found: Vec<_> = batches[i]
            .iter()
            .filter_map(|&pid| Some((pid, of(pid).ok()?.page_type)))
            .collect();
        types.lock().extend(found);
        Ok(())
    });
    debug_assert!(read.is_ok());
    let mut types = types.into_inner();
    types.sort_unstable_by_key(|&(pid, _)| pid);
    types
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paged::format::{L2pKeys, index_set_child, init_index};

    /// A page that was freed while a tree still had it, and is in another tree now.
    #[test]
    fn a_page_of_two_trees_must_be_right_for_both() {
        let dir = tempfile::TempDir::new().unwrap();
        let store = PageStore::create(dir.path().join("pages")).unwrap();
        let index = |level, child: Option<PageId>| {
            let pid = store.allocate().unwrap();
            let mut page = Page::zeroed();
            init_index(&mut page, 1, level, L2pKeys::new(0, 1));
            if let Some(child) = child {
                index_set_child(&mut page, 3, child);
            }
            page.seal();
            store.write_page(pid, &page).unwrap();
            pid
        };
        let shared = index(1, None);
        let of_two = index(2, Some(shared));
        let top = index(3, Some(of_two));
        // A tree that has grown has the root of its snapshot below its own.
        for roots in [[of_two, top], [top, of_two], [shared, top]] {
            assert_eq!(l2p_pages(&store, &roots).unwrap().len(), 3, "{roots:?}");
        }
        let wrong = index(3, Some(shared));
        for roots in [[of_two, wrong], [wrong, of_two], [top, wrong], [wrong, top], [shared, wrong]] {
            let error = l2p_pages(&store, &roots).unwrap_err();
            assert!(matches!(error, MetaDbError::Corruption(_)), "{roots:?}: {error}");
        }
    }
}
