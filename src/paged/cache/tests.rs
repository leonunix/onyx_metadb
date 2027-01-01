use super::*;
use crate::config::PAGE_SIZE;
use crate::paged::format::{SLOT_LBAS, index_set_child, leaf_get, leaf_write};
use crate::paged::leaf::{Encoder, Mapping};
use crate::paged::{L2pKeys, L2pValue};
use tempfile::TempDir;

fn mk_store() -> (TempDir, Arc<PageStore>) {
    let dir = TempDir::new().unwrap();
    let ps = Arc::new(PageStore::create(dir.path().join("p.onyx_meta")).unwrap());
    (dir, ps)
}

fn v(byte: u8) -> L2pValue {
    crate::testing::l2p_value(byte.into())
}

/// Make `page` a leaf with these mappings.
fn fill(page: &mut Page, values: &[(usize, L2pValue)]) {
    let mut mappings = [Mapping::NONE; SLOT_LBAS];
    for (lba, value) in values {
        mappings[*lba] = Mapping::parse(value).unwrap();
    }
    let mut payload = [0; crate::page::PAGE_PAYLOAD_SIZE];
    Encoder::default().encode(&mappings, &mut payload).unwrap();
    leaf_write(page, 1, values.len() as u16, &payload);
}

#[test]
fn alloc_leaf_and_index_tagged_correctly() {
    let (_d, ps) = mk_store();
    let mut buf = PageBuf::new(ps);
    let leaf = buf.alloc_leaf(1).unwrap();
    let idx = buf.alloc_index(1, 2, L2pKeys::WHOLE).unwrap();
    assert_eq!(buf.read_level(leaf).unwrap(), 0);
    assert_eq!(buf.read_level(idx).unwrap(), 2);
}

#[test]
fn release_unused_allocations_returns_partial_batch_to_page_store() {
    let (_d, ps) = mk_store();
    let mut buf = PageBuf::new(ps.clone());
    let live = buf.alloc_leaf(1).unwrap();
    let unused = buf.unused_allocation_ids();

    assert_eq!(unused.len(), LOCAL_ALLOC_RUN_PAGES - 1);
    assert_eq!(buf.release_unused_allocations(7).unwrap(), unused.len());
    assert!(buf.unused_allocation_ids().is_empty());
    assert_eq!(ps.deferred_free_len(), unused.len());
    let deferred_after_first = ps.deferred_free_len();
    assert_eq!(buf.release_unused_allocations(8).unwrap(), 0);
    assert_eq!(ps.deferred_free_len(), deferred_after_first);

    let reclaimed = ps.try_reclaim().unwrap();
    assert_eq!(reclaimed.reclaimed.len(), unused.len());
    assert_eq!(ps.high_water(), live + 1);
    assert_eq!(
        ps.read_page_unchecked(live).unwrap().bytes(),
        &[0; PAGE_SIZE]
    );
}

#[test]
fn drop_returns_unused_allocations_to_deferred_reclaim() {
    let (_d, ps) = mk_store();
    let unused = {
        let mut buf = PageBuf::new(ps.clone());
        let _live = buf.alloc_leaf(1).unwrap();
        buf.unused_allocation_ids()
    };

    assert_eq!(unused.len(), LOCAL_ALLOC_RUN_PAGES - 1);
    assert_eq!(ps.deferred_free_len(), unused.len());
    let reclaimed = ps.try_reclaim().unwrap();
    assert_eq!(reclaimed.reclaimed.len(), unused.len());
}

#[test]
fn flush_persists_leaf_content() {
    let (_d, ps) = mk_store();
    let mut buf = PageBuf::new(ps.clone());
    let pid = buf.alloc_leaf(1).unwrap();
    let v = v(0x42);
    fill(buf.modify(pid, 1).unwrap(), &[(5, v)]);
    buf.flush().unwrap();

    let mut buf2 = PageBuf::new(ps);
    let p = buf2.read(pid).unwrap();
    assert_eq!(leaf_get(p, 5).unwrap(), Some(v));
}

#[test]
fn install_flushed_snapshot_page_detaches_dirty_copy() {
    let (_d, ps) = mk_store();
    let mut buf = PageBuf::new(ps.clone());
    let pid = buf.alloc_leaf(1).unwrap();
    let v = v(0x42);
    fill(buf.modify(pid, 1).unwrap(), &[(5, v)]);

    let flushed = buf.dirty_snapshot().write(1).unwrap();
    let mut sealed_pages = Vec::new();
    flushed.append_sealed_pages(&mut sealed_pages);
    ps.write_sealed_page_runs(sealed_pages).unwrap();
    ps.sync().unwrap();
    assert_eq!(buf.dirty_count(), 1);
    assert_eq!(
        buf.install_flushed_snapshot_page(&flushed, 0),
        Some((pid, true))
    );

    assert!(!buf.contains(pid));
    assert_eq!(buf.dirty_count(), 0);
    let page = buf.read(pid).unwrap();
    assert_eq!(leaf_get(page, 5).unwrap(), Some(v));
}

#[test]
fn install_flushed_snapshot_page_keeps_newer_dirty_copy() {
    let (_d, ps) = mk_store();
    let mut buf = PageBuf::new(ps);
    let pid = buf.alloc_leaf(1).unwrap();
    let first = v(0x42);
    let second = v(0x24);
    fill(buf.modify(pid, 1).unwrap(), &[(5, first)]);

    let snapshot = buf.dirty_snapshot();
    fill(buf.modify(pid, 2).unwrap(), &[(5, first), (6, second)]);
    let flushed = snapshot.write(1).unwrap();

    assert_eq!(
        buf.install_flushed_snapshot_page(&flushed, 0),
        Some((pid, false))
    );
    assert!(buf.contains(pid));
    assert_eq!(buf.dirty_count(), 1);
    let page = buf.read(pid).unwrap();
    assert_eq!(leaf_get(page, 5).unwrap(), Some(first));
    assert_eq!(leaf_get(page, 6).unwrap(), Some(second));
}

#[test]
fn dirty_index_tracks_mutation_install_and_forget() {
    let (_d, ps) = mk_store();
    let mut buf = PageBuf::new(ps.clone());
    let first = buf.alloc_leaf(1).unwrap();
    let second = buf.alloc_leaf(1).unwrap();
    assert_eq!(buf.dirty_count(), 2);

    let snapshot = buf.dirty_snapshot_capped(1);
    assert_eq!(snapshot.pages_count(), 1);
    let flushed = snapshot.write(1).unwrap();
    let mut sealed = Vec::new();
    flushed.append_sealed_pages(&mut sealed);
    ps.write_sealed_page_runs(sealed).unwrap();
    ps.sync().unwrap();
    assert_eq!(
        buf.install_flushed_snapshot_page(&flushed, 0),
        Some((first.min(second), true))
    );
    assert_eq!(buf.dirty_count(), 1);

    buf.forget(first.max(second));
    assert_eq!(buf.dirty_count(), 0);
    assert!(buf.iter_dirty().next().is_none());
}

#[test]
fn page_store_reclaim_requires_cache_invalidation_before_reuse() {
    let (_d, ps) = mk_store();
    let page_cache = Arc::new(PageCache::new(ps.clone(), DEFAULT_PAGE_CACHE_BYTES));
    let mut buf = PageBuf::with_cache(ps.clone(), page_cache.clone());
    let pid = buf.alloc_leaf(1).unwrap();
    let old = v(0x11);
    fill(buf.modify(pid, 1).unwrap(), &[(7, old)]);
    buf.flush().unwrap();
    assert_eq!(leaf_get(buf.read(pid).unwrap(), 7).unwrap(), Some(old));

    ps.free(pid, 2).unwrap();
    ps.try_reclaim().unwrap();

    let reused = ps.allocate().unwrap();
    assert_eq!(reused, pid);
    let mut page = Page::zeroed();
    init_leaf(&mut page, 3);
    let new = v(0x22);
    fill(&mut page, &[(7, new)]);
    page.seal();
    ps.write_page(reused, &page).unwrap();

    let mut stale_buf = PageBuf::with_cache(ps.clone(), page_cache.clone());
    assert_eq!(
        leaf_get(stale_buf.read(reused).unwrap(), 7).unwrap(),
        Some(old),
        "PageStore-only reclaim leaves the shared cache stale"
    );

    page_cache.invalidate(reused);
    let mut fresh_buf = PageBuf::with_cache(ps, page_cache);
    assert_eq!(
        leaf_get(fresh_buf.read(reused).unwrap(), 7).unwrap(),
        Some(new)
    );
}

#[test]
fn alloc_leaf_invalidates_reused_pinned_index_page() {
    let (_d, ps) = mk_store();
    let page_cache = Arc::new(PageCache::new_with_pin_budget(
        ps.clone(),
        DEFAULT_PAGE_CACHE_BYTES,
        PAGE_SIZE as u64,
    ));
    let mut buf = PageBuf::with_cache(ps.clone(), page_cache.clone());
    let idx = buf.alloc_index(1, 1, L2pKeys::WHOLE).unwrap();
    buf.flush().unwrap();
    assert_eq!(buf.read_level(idx).unwrap(), 1);
    assert_eq!(page_cache.pinned_pages(), 1);

    ps.free(idx, 2).unwrap();
    ps.try_reclaim().unwrap();
    buf.alloc_pool.push(idx);

    let reused = buf.alloc_leaf(3).unwrap();
    assert_eq!(reused, idx);
    assert_eq!(
        page_cache.pinned_pages(),
        0,
        "fresh allocation must evict the stale pinned index incarnation"
    );
    assert_eq!(buf.read_level(reused).unwrap(), 0);
    let v = v(0x33);
    fill(buf.modify(reused, 3).unwrap(), &[(7, v)]);
    buf.flush().unwrap();

    // A fresh PageBuf reopen reads the leaf straight from disk. (Per-L2P-page
    // refcounting was deleted, so there is no longer a private page-rc store
    // to clobber the leaf via the `alloc_pool.push` free-list hack.)
    let mut fresh = PageBuf::with_cache(ps, page_cache);
    assert_eq!(fresh.read_level(reused).unwrap(), 0);
    assert_eq!(
        leaf_get(fresh.read(reused).unwrap(), 7).unwrap(),
        Some(v)
    );
}

#[test]
fn checkpoint_install_invalidates_stale_leaf_cache_entry() {
    let (_d, ps) = mk_store();
    let page_cache = Arc::new(PageCache::new(ps.clone(), DEFAULT_PAGE_CACHE_BYTES));
    let mut old = Page::zeroed();
    init_index(&mut old, 1, 1, L2pKeys::WHOLE);
    old.seal();
    ps.write_page(1, &old).unwrap();
    page_cache.insert(1, Arc::new(old));

    let mut buf = PageBuf::with_cache(ps, page_cache.clone());
    buf.alloc_pool.push(1);
    let leaf = buf.alloc_leaf(2).unwrap();
    assert_eq!(leaf, 1);
    let v = v(0x44);
    fill(buf.modify(leaf, 2).unwrap(), &[(9, v)]);

    let flushed = buf.dirty_snapshot().write(1).unwrap();
    let mut sealed_pages = Vec::new();
    flushed.append_sealed_pages(&mut sealed_pages);
    buf.page_store.write_sealed_page_runs(sealed_pages).unwrap();
    buf.page_store.sync().unwrap();
    assert_eq!(
        buf.install_flushed_snapshot_page(&flushed, 0),
        Some((leaf, true))
    );

    let mut fresh = PageBuf::with_cache(buf.page_store.clone(), page_cache);
    assert_eq!(fresh.read_level(leaf).unwrap(), 0);
    assert_eq!(
        leaf_get(fresh.read(leaf).unwrap(), 9).unwrap(),
        Some(v)
    );
}

#[test]
fn cow_clone_invalidates_reused_pinned_index_page() {
    let (_d, ps) = mk_store();
    let page_cache = Arc::new(PageCache::new_with_pin_budget(
        ps.clone(),
        DEFAULT_PAGE_CACHE_BYTES,
        PAGE_SIZE as u64,
    ));
    let mut buf = PageBuf::with_cache(ps.clone(), page_cache.clone());
    let stale_idx = buf.alloc_index(1, 1, L2pKeys::WHOLE).unwrap();
    let live_leaf = buf.alloc_leaf(1).unwrap();
    buf.flush().unwrap();
    assert_eq!(buf.read_level(stale_idx).unwrap(), 1);
    assert_eq!(page_cache.pinned_pages(), 1);
    buf.alloc_pool.clear();

    // `cow_for_write` always copies now (per-L2P-page refcounting deleted), so
    // no rc bump is needed to force the clone allocation.
    ps.free(stale_idx, 2).unwrap();
    ps.try_reclaim().unwrap();

    let new_leaf = buf.cow_for_write(live_leaf, 3).unwrap();
    assert_eq!(new_leaf, stale_idx);
    assert_eq!(
        page_cache.pinned_pages(),
        0,
        "COW allocation must evict the stale pinned index incarnation"
    );
    assert_eq!(buf.read_level(new_leaf).unwrap(), 0);
    buf.flush().unwrap();

    let mut fresh = PageBuf::with_cache(ps, page_cache);
    assert_eq!(fresh.read_level(new_leaf).unwrap(), 0);
}

/// The saved free list has the parked pages as free. One that is in a tree the manifest
/// names must not be among them, nor one that went back and may be anyone's by then.
#[test]
fn pages_are_parked_until_the_tree_is_named() {
    let (_d, ps) = mk_store();
    let parked = || ps.parked_pages();
    let mut buf = PageBuf::new(ps.clone());
    let old = buf.alloc_leaf(1).unwrap();
    assert_eq!(parked(), 0, "a manifest may name it any time");
    assert!(buf.name_pages().is_empty());
    let reserved = LOCAL_ALLOC_RUN_PAGES - 1;
    assert_eq!(parked(), reserved);

    let new = buf.alloc_leaf(2).unwrap();
    let freed = buf.alloc_leaf(2).unwrap();
    buf.free(freed, 2).unwrap();
    buf.free(old, 2).unwrap();
    assert_eq!(parked(), reserved - 1);
    let named = buf.name_pages();
    assert_eq!(named.iter().copied().collect::<Vec<_>>(), [new]);
    ps.unpark_each(named);
    assert_eq!(parked(), reserved - 2);

    // A new batch is parked as well.
    for _ in 0..reserved {
        buf.alloc_leaf(3).unwrap();
    }
    assert_eq!(parked(), reserved - 2 + LOCAL_ALLOC_RUN_PAGES);
    buf.release_unused_allocations(4).unwrap();
    assert_eq!(parked(), reserved);
    assert_eq!(buf.name_pages().len(), reserved);
}
