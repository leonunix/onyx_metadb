use super::*;
use crate::metrics::MetaMetrics;
use tempfile::TempDir;

fn make_array() -> (TempDir, PagedRefcountArray) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pages");
    let page_store = Arc::new(PageStore::create(&path).unwrap());
    let page_cache = Arc::new(PageCache::new(page_store.clone(), 64 * 1024 * 1024));
    let array = PagedRefcountArray::create(page_store, page_cache).unwrap();
    (dir, array)
}

fn pending(delta: i64, lsn: Lsn) -> Pending {
    Pending {
        delta,
        last_lsn: lsn,
    }
}

#[test]
fn empty_array_returns_zero_for_any_pba() {
    let (_dir, a) = make_array();
    assert_eq!(a.get(0).unwrap(), RcEntry::ZERO);
    assert_eq!(a.get(99_999).unwrap(), RcEntry::ZERO);
    assert_eq!(a.allocated_data_pages(), 0);
}

#[test]
fn apply_deltas_persists_one_entry() {
    let (_dir, a) = make_array();
    a.apply_deltas(vec![(7, pending(1, 100))]).unwrap();
    let e = a.get(7).unwrap();
    assert_eq!(
        e,
        RcEntry {
            rc: 1,
            birth_lsn: 100
        }
    );
    assert_eq!(a.allocated_data_pages(), 1);
    assert_eq!(a.page_lsn(7).unwrap(), 100);
}

#[test]
fn apply_deltas_groups_same_page_into_one_io() {
    let (_dir, a) = make_array();
    // All 3 PBAs land in page_idx=0
    a.apply_deltas(vec![
        (1, pending(1, 100)),
        (2, pending(2, 101)),
        (3, pending(5, 102)),
    ])
    .unwrap();
    assert_eq!(a.get(1).unwrap().rc, 1);
    assert_eq!(a.get(2).unwrap().rc, 2);
    assert_eq!(a.get(3).unwrap().rc, 5);
    assert_eq!(a.allocated_data_pages(), 1);
}

#[test]
fn apply_deltas_spans_multiple_pages() {
    let (_dir, a) = make_array();
    let pba_p0 = 5;
    let pba_p1 = (ENTRIES_PER_PAGE + 7) as Pba;
    let pba_p3 = (ENTRIES_PER_PAGE * 3 + 1) as Pba;
    a.apply_deltas(vec![
        (pba_p0, pending(1, 100)),
        (pba_p1, pending(1, 101)),
        (pba_p3, pending(1, 102)),
    ])
    .unwrap();
    assert_eq!(a.get(pba_p0).unwrap().rc, 1);
    assert_eq!(a.get(pba_p1).unwrap().rc, 1);
    assert_eq!(a.get(pba_p3).unwrap().rc, 1);
    // page_idx 2 is a hole; page_table grows to 4 but only 3 data pages are allocated.
    assert_eq!(a.allocated_data_pages(), 3);
}

#[test]
fn checkpoint_stage_batches_existing_page_cache_misses() {
    const PAGE_COUNT: usize = 8;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pages");
    let page_store = Arc::new(PageStore::create(&path).unwrap());
    let metrics = Arc::new(MetaMetrics::new());
    page_store.attach_metrics(metrics.clone());
    let page_cache = Arc::new(PageCache::new(page_store.clone(), 64 * 1024 * 1024));
    let array = PagedRefcountArray::create(page_store, page_cache.clone()).unwrap();
    let pbas: Vec<Pba> = (0..PAGE_COUNT)
        .map(|page_idx| (page_idx * ENTRIES_PER_PAGE + 7) as Pba)
        .collect();

    array
        .apply_deltas(
            pbas.iter()
                .copied()
                .map(|pba| (pba, pending(1, 100)))
                .collect(),
        )
        .unwrap();
    let page_ids = array.inner.lock().page_table.clone();
    for page_id in page_ids {
        page_cache.invalidate(page_id);
    }

    let before = metrics.snapshot();
    let staged = array
        .stage_deltas_in_memory(
            pbas.iter()
                .copied()
                .map(|pba| (pba, pending(1, 200)))
                .collect(),
            false,
        )
        .unwrap();
    let after = metrics.snapshot();

    assert_eq!(after.meta_io_read_calls - before.meta_io_read_calls, 1);
    assert_eq!(
        after.meta_io_read_ops - before.meta_io_read_ops,
        PAGE_COUNT as u64
    );
    array.write_staged_pages(&staged).unwrap();
    for pba in pbas {
        assert_eq!(array.get(pba).unwrap().rc, 2);
        assert_eq!(array.page_lsn(pba).unwrap(), 200);
    }
}

#[test]
fn checkpoint_stage_bounds_base_page_read_batches() {
    const PAGE_COUNT: usize = STAGE_BASE_READ_BATCH_PAGES + 1;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pages");
    let page_store = Arc::new(PageStore::create(&path).unwrap());
    let metrics = Arc::new(MetaMetrics::new());
    page_store.attach_metrics(metrics.clone());
    let page_cache = Arc::new(PageCache::new(page_store.clone(), 64 * 1024 * 1024));
    let array = PagedRefcountArray::create(page_store, page_cache.clone()).unwrap();
    let pbas: Vec<Pba> = (0..PAGE_COUNT)
        .map(|page_idx| (page_idx * ENTRIES_PER_PAGE + 7) as Pba)
        .collect();

    array
        .apply_deltas(
            pbas.iter()
                .copied()
                .map(|pba| (pba, pending(1, 100)))
                .collect(),
        )
        .unwrap();
    for page_id in array.inner.lock().page_table.clone() {
        page_cache.invalidate(page_id);
    }

    let before = metrics.snapshot();
    let staged = array
        .stage_deltas_in_memory(
            pbas.iter()
                .copied()
                .map(|pba| (pba, pending(1, 200)))
                .collect(),
            false,
        )
        .unwrap();
    let after = metrics.snapshot();

    assert_eq!(after.meta_io_read_calls - before.meta_io_read_calls, 2);
    assert_eq!(
        after.meta_io_read_ops - before.meta_io_read_ops,
        PAGE_COUNT as u64
    );
    array.write_staged_pages(&staged).unwrap();
    assert_eq!(array.get(pbas[0]).unwrap().rc, 2);
    assert_eq!(array.get(*pbas.last().unwrap()).unwrap().rc, 2);
}

#[test]
fn checkpoint_stage_preserves_rollback_deltas_while_grouping_pages() {
    let (_dir, array) = make_array();
    let p0 = 7;
    let p1 = (ENTRIES_PER_PAGE + 9) as Pba;
    array
        .apply_deltas(vec![(p0, pending(1, 100)), (p1, pending(2, 100))])
        .unwrap();

    // Same-PBA entries model the all-slot recovery fold. Their relative order
    // must survive page grouping, and the caller must retain every entry for a
    // possible checkpoint abort.
    let mut deltas = vec![
        (p1, pending(1, 201)),
        (p0, pending(1, 200)),
        (p0, pending(-1, 202)),
    ];
    let staged = array
        .stage_deltas_in_memory_preserving(&mut deltas, false, &[])
        .unwrap();

    assert_eq!(deltas.len(), 3);
    assert_eq!(deltas[0].0, p0);
    assert_eq!(deltas[1].0, p0);
    assert_eq!(deltas[0].1.last_lsn, 200);
    assert_eq!(deltas[1].1.last_lsn, 202);
    array.write_staged_pages(&staged).unwrap();
    assert_eq!(array.get(p0).unwrap().rc, 1);
    assert_eq!(array.get(p1).unwrap().rc, 3);
}

#[test]
fn batch_get_returns_entries_and_page_generations_in_input_order() {
    let (_dir, a) = make_array();
    let p0 = 5;
    let p1 = (ENTRIES_PER_PAGE + 7) as Pba;
    a.apply_deltas(vec![(p0, pending(2, 100)), (p1, pending(3, 200))])
        .unwrap();

    let got = a.get_many_with_page_lsn(&[p1, 99_999, p0, p1]).unwrap();
    assert_eq!(got[0].0.rc, 3);
    assert_eq!(got[0].1, 200);
    assert_eq!(got[1], (RcEntry::ZERO, 0));
    assert_eq!(got[2].0.rc, 2);
    assert_eq!(got[2].1, 100);
    assert_eq!(got[3], got[0]);
}

#[test]
fn sorted_batch_get_preserves_contiguous_slots_from_the_same_page() {
    let (_dir, a) = make_array();
    let p0 = 5;
    let p0_next = 6;
    let p1 = (ENTRIES_PER_PAGE + 7) as Pba;
    a.apply_deltas(vec![
        (p0, pending(2, 100)),
        (p0_next, pending(4, 101)),
        (p1, pending(3, 200)),
    ])
    .unwrap();

    let got = a.get_many_with_page_lsn(&[p0, p0_next, p1]).unwrap();
    assert_eq!(got[0].0.rc, 2);
    assert_eq!(got[0].1, 101);
    assert_eq!(got[1].0.rc, 4);
    assert_eq!(got[1].1, 101);
    assert_eq!(got[2].0.rc, 3);
    assert_eq!(got[2].1, 200);
}

#[test]
fn sorted_batch_get_handles_page_boundaries_holes_and_reverse_pid_order() {
    let (_dir, a) = make_array();
    let p0 = 5;
    let p0_last = (ENTRIES_PER_PAGE - 1) as Pba;
    let p1 = (ENTRIES_PER_PAGE + 7) as Pba;
    let hole = (ENTRIES_PER_PAGE * 2 + 9) as Pba;
    let p3 = (ENTRIES_PER_PAGE * 3 + 11) as Pba;

    // Allocate the high logical page first so physical PageId order is the
    // reverse of logical page order.
    a.apply_deltas(vec![(p3, pending(5, 300))]).unwrap();
    a.apply_deltas(vec![
        (p0, pending(2, 100)),
        (p0_last, pending(4, 101)),
        (p1, pending(3, 200)),
    ])
    .unwrap();

    let got = a
        .get_many_with_page_lsn(&[p0, p0_last, p1, hole, p3])
        .unwrap();
    assert_eq!(got[0].0.rc, 2);
    assert_eq!(got[0].1, 101);
    assert_eq!(got[1].0.rc, 4);
    assert_eq!(got[1].1, 101);
    assert_eq!(got[2].0.rc, 3);
    assert_eq!(got[2].1, 200);
    assert_eq!(got[3], (RcEntry::ZERO, 0));
    assert_eq!(got[4].0.rc, 5);
    assert_eq!(got[4].1, 300);
}

#[test]
fn round_trip_via_open() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pages");
    let meta_page_id;
    {
        let page_store = Arc::new(PageStore::create(&path).unwrap());
        let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
        let a = PagedRefcountArray::create(page_store.clone(), page_cache).unwrap();
        a.apply_deltas(vec![
            (10, pending(3, 100)),
            ((ENTRIES_PER_PAGE * 2 + 5) as Pba, pending(7, 200)),
        ])
        .unwrap();
        a.flush_meta().unwrap();
        meta_page_id = a.meta_page_id();
    }
    // Reopen
    let page_store = Arc::new(PageStore::open(&path).unwrap());
    let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
    let a = PagedRefcountArray::open(page_store, page_cache, meta_page_id).unwrap();
    assert_eq!(
        a.get(10).unwrap(),
        RcEntry {
            rc: 3,
            birth_lsn: 100
        }
    );
    assert_eq!(
        a.get((ENTRIES_PER_PAGE * 2 + 5) as Pba).unwrap(),
        RcEntry {
            rc: 7,
            birth_lsn: 200
        }
    );
    assert_eq!(a.get(0).unwrap(), RcEntry::ZERO);
    assert_eq!(a.allocated_data_pages(), 2);
}

#[test]
fn iter_live_skips_zero_slots() {
    let (_dir, a) = make_array();
    a.apply_deltas(vec![
        (1, pending(5, 1)),
        (3, pending(0, 0)), // no-op, stays zero
        (7, pending(9, 2)),
    ])
    .unwrap();
    let live = a.iter_live().unwrap();
    assert_eq!(live.len(), 2);
    assert_eq!(
        live[0],
        (
            1,
            RcEntry {
                rc: 5,
                birth_lsn: 1
            }
        )
    );
    assert_eq!(
        live[1],
        (
            7,
            RcEntry {
                rc: 9,
                birth_lsn: 2
            }
        )
    );
}

#[test]
fn page_idx_beyond_the_map_root_grows_a_level() {
    // A page_idx past the root's fan-out must grow the map a level instead of
    // failing, and still round-trip.
    let (_dir, a) = make_array();
    let big_pba = ((crate::page_map::ROOT_FANOUT + 1) * ENTRIES_PER_PAGE) as Pba;
    a.apply_deltas(vec![(big_pba, pending(1, 1))]).unwrap();
    a.flush_meta().unwrap();
    assert_eq!(a.get(big_pba).unwrap().rc, 1);
    let reopened =
        PagedRefcountArray::open(a.page_store.clone(), a.page_cache.clone(), a.meta_page_id())
            .unwrap();
    assert_eq!(reopened.get(big_pba).unwrap().rc, 1);
}

#[test]
fn referenced_page_ids_include_map_and_non_hole_data_pages() {
    let (_dir, a) = make_array();
    let pbas = [7, ((crate::page_map::ROOT_FANOUT + 1) * ENTRIES_PER_PAGE + 3) as Pba];
    a.apply_deltas(pbas.into_iter().map(|pba| (pba, pending(1, 1))).collect())
        .unwrap();
    a.flush_meta().unwrap();

    let inner = a.inner.lock();
    let mut expected: std::collections::HashSet<PageId> =
        inner.map.referenced_pids().into_iter().collect();
    expected.extend(inner.page_table.iter().copied().filter(|pid| *pid != 0));
    drop(inner);

    let actual: std::collections::HashSet<PageId> =
        PagedRefcountArray::referenced_page_ids(&a.page_store, a.meta_page_id())
            .unwrap()
            .into_iter()
            .collect();
    assert_eq!(actual, expected);
}

#[test]
fn a_fold_never_rewrites_a_published_page() {
    let (_dir, a) = make_array();
    a.apply_deltas(vec![(7, pending(1, 1)), (900, pending(2, 2))]).unwrap();
    a.flush_meta().unwrap();
    let root = a.meta_page_id();
    a.published(root);
    let published: std::collections::HashSet<PageId> =
        PagedRefcountArray::referenced_page_ids(&a.page_store, root)
            .unwrap()
            .into_iter()
            .collect();

    let staged = a
        .stage_deltas_in_memory(vec![(7, pending(1, 3)), (900, pending(-1, 4))], false)
        .unwrap();
    for page in &staged.pages {
        assert!(!published.contains(&page.page_id), "fold rewrote published pid");
        assert!(published.contains(&page.replaced), "COW names the replaced pid");
    }
    a.write_staged_pages(&staged).unwrap();
    let map = a.build_map().unwrap().expect("table changed");
    for (pid, _) in map.sealed() {
        assert!(!published.contains(pid), "map rewrote a published node");
    }
    // The published root still reads the pre-fold ledger.
    let old = PagedRefcountArray::open(a.page_store.clone(), a.page_cache.clone(), root).unwrap();
    assert_eq!(old.get(7).unwrap().rc, 1);
    assert_eq!(old.get(900).unwrap().rc, 2);

    a.page_store.write_sealed_page_runs(map.sealed().to_vec()).unwrap();
    a.install_map(map);
    let new_root = a.meta_page_id();
    let released: std::collections::HashSet<PageId> =
        a.published(new_root).into_iter().collect();
    assert!(!released.is_empty());
    assert!(released.is_subset(&published), "only published pids are released");
    let new = PagedRefcountArray::open(a.page_store.clone(), a.page_cache.clone(), new_root)
        .unwrap();
    assert_eq!(new.get(7).unwrap().rc, 2);
    assert_eq!(new.get(900).unwrap().rc, 1);
}

#[test]
fn abort_of_a_cow_fold_restores_the_published_page() {
    let (_dir, a) = make_array();
    a.apply_deltas(vec![(7, pending(1, 1))]).unwrap();
    a.flush_meta().unwrap();
    a.published(a.meta_page_id());
    let before = a.inner.lock().page_table.clone();
    let staged = a
        .stage_deltas_in_memory(vec![(7, pending(4, 3))], false)
        .unwrap();
    assert_eq!(a.get(7).unwrap().rc, 5);
    a.abort_staged_deltas(&staged, 0);
    assert_eq!(a.inner.lock().page_table, before);
    assert_eq!(a.get(7).unwrap().rc, 1);
}

#[test]
fn reapply_idempotency_via_page_lsn_skip_is_callers_job() {
    // The array itself does not skip — replay-skip is enforced
    // by the caller (RcShard::stage / commit apply path) reading
    // page_lsn() and comparing against op LSN. Here we just
    // confirm the page_lsn machinery works.
    let (_dir, a) = make_array();
    a.apply_deltas(vec![(0, pending(1, 100))]).unwrap();
    assert_eq!(a.page_lsn(0).unwrap(), 100);
    a.apply_deltas(vec![(0, pending(1, 200))]).unwrap();
    assert_eq!(a.page_lsn(0).unwrap(), 200);
    assert_eq!(a.get(0).unwrap().rc, 2);
}

// ---- dirty-staged overlay (the 2026-06-11 rc_authoritative case) ----
//
// `stage_deltas_in_memory` publishes the pid in `page_table` and seeds
// the shared LRU, but the disk write happens later (the flush's
// `write_sealed_page_runs` batch). These tests simulate the window's
// LRU eviction with `page_cache.invalidate` and assert reads are served
// from the staged overlay instead of falling through to disk (which,
// for a fresh page, holds unwritten zeros -> PageMagicMismatch).

fn make_array_with_cache() -> (TempDir, Arc<PageCache>, PagedRefcountArray) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pages");
    let page_store = Arc::new(PageStore::create(&path).unwrap());
    let page_cache = Arc::new(PageCache::new(page_store.clone(), 64 * 1024 * 1024));
    let array = PagedRefcountArray::create(page_store, page_cache.clone()).unwrap();
    (dir, page_cache, array)
}

#[test]
fn staged_fresh_page_survives_cache_eviction() {
    let (_dir, cache, a) = make_array_with_cache();
    let staged = a
        .stage_deltas_in_memory(vec![(7, pending(1, 100))], false)
        .unwrap();
    assert_eq!(staged.pages.len(), 1);
    assert!(staged.pages[0].is_fresh);
    // Simulate LRU eviction before the page bytes are durable.
    cache.invalidate(staged.pages[0].page_id);
    // Pre-overlay this read fell through to disk and failed with
    // PageMagicMismatch(0x0): the fresh pid's backing was never written.
    let e = a.get(7).unwrap();
    assert_eq!(e.rc, 1);
    assert_eq!(e.birth_lsn, 100);
    assert_eq!(a.page_lsn(7).unwrap(), 100);
}

#[test]
fn sorted_batch_get_mixes_cache_miss_hole_and_staged_overlay() {
    let (_dir, cache, a) = make_array_with_cache();
    let durable_pba = 7;
    let hole_pba = (ENTRIES_PER_PAGE + 3) as Pba;
    let staged_pba = (ENTRIES_PER_PAGE * 2 + 5) as Pba;
    let staged_next = staged_pba + 1;

    a.apply_deltas(vec![(durable_pba, pending(2, 100))])
        .unwrap();
    let durable_pid = a.inner.lock().page_table[0];
    cache.invalidate(durable_pid);
    let staged = a
        .stage_deltas_in_memory(
            vec![
                (staged_pba, pending(3, 200)),
                (staged_next, pending(4, 201)),
            ],
            false,
        )
        .unwrap();
    cache.invalidate(staged.pages[0].page_id);

    let got = a
        .get_many_sorted_with_page_lsn(&[durable_pba, hole_pba, staged_pba, staged_next])
        .unwrap();
    assert_eq!(got[0].0.rc, 2);
    assert_eq!(got[0].1, 100);
    assert_eq!(got[1], (RcEntry::ZERO, 0));
    assert_eq!(got[2].0.rc, 3);
    assert_eq!(got[2].1, 201);
    assert_eq!(got[3].0.rc, 4);
    assert_eq!(got[3].1, 201);
}

#[test]
fn staged_existing_page_eviction_reads_post_fold_not_disk_stale() {
    let (_dir, cache, a) = make_array_with_cache();
    // Durable base: rc=1 on disk.
    a.apply_deltas(vec![(7, pending(1, 100))]).unwrap();
    // Second fold staged but NOT yet written.
    let staged = a
        .stage_deltas_in_memory(vec![(7, pending(1, 200))], false)
        .unwrap();
    assert!(!staged.pages[0].is_fresh);
    cache.invalidate(staged.pages[0].page_id);
    // Pre-overlay this read returned the PRE-fold disk content (rc=1):
    // a silent under-count once the caller's delta slot was cleared.
    assert_eq!(a.get(7).unwrap().rc, 2);
    assert_eq!(a.page_lsn(7).unwrap(), 200);
}

#[test]
fn clear_staged_after_write_falls_back_to_disk_truth() {
    let (_dir, cache, a) = make_array_with_cache();
    let staged = a
        .stage_deltas_in_memory(vec![(7, pending(3, 100))], false)
        .unwrap();
    a.write_staged_pages(&staged).unwrap(); // clears the overlay
    cache.invalidate(staged.pages[0].page_id);
    // Overlay is gone; this read must come from disk and still be the
    // staged content (the write made it durable).
    assert_eq!(a.get(7).unwrap().rc, 3);
    assert!(a.inner.lock().staged_overlay.is_empty());
}

#[test]
fn clear_staged_is_ptr_eq_gated_against_newer_restage() {
    let (_dir, _cache, a) = make_array_with_cache();
    let first = a
        .stage_deltas_in_memory(vec![(7, pending(1, 100))], false)
        .unwrap();
    // Re-stage the same page (newer fold) before the first clear runs.
    let second = a
        .stage_deltas_in_memory(vec![(8, pending(1, 200))], false)
        .unwrap();
    assert_eq!(first.pages[0].page_id, second.pages[0].page_id);
    // A stale clear for the FIRST fold must not drop the SECOND fold's
    // overlay entry.
    a.clear_staged(&first);
    assert!(!a.inner.lock().staged_overlay.is_empty());
    a.clear_staged(&second);
    assert!(a.inner.lock().staged_overlay.is_empty());
}

#[test]
fn abort_removes_overlay_before_freeing_fresh_pid() {
    let (_dir, cache, a) = make_array_with_cache();
    let staged = a
        .stage_deltas_in_memory(vec![(7, pending(1, 100))], false)
        .unwrap();
    let pid = staged.pages[0].page_id;
    a.abort_staged_deltas(&staged, 100);
    assert!(a.inner.lock().staged_overlay.is_empty());
    // page_table entry reset: reads resolve to ZERO, no overlay shadow.
    assert_eq!(a.get(7).unwrap(), RcEntry::ZERO);
    cache.invalidate(pid);
    assert_eq!(a.get(7).unwrap(), RcEntry::ZERO);
}

#[test]
fn restage_after_eviction_uses_staged_base_not_disk() {
    let (_dir, cache, a) = make_array_with_cache();
    // Fold 1 staged (slot 7), never written, then evicted from the LRU.
    let first = a
        .stage_deltas_in_memory(vec![(7, pending(1, 100))], false)
        .unwrap();
    cache.invalidate(first.pages[0].page_id);
    // Fold 2 on the same page (slot 8) must base itself on fold 1's
    // staged content (overlay), not the unwritten disk page.
    let second = a
        .stage_deltas_in_memory(vec![(8, pending(1, 200))], false)
        .unwrap();
    assert_eq!(first.pages[0].page_id, second.pages[0].page_id);
    assert_eq!(a.get(7).unwrap().rc, 1);
    assert_eq!(a.get(8).unwrap().rc, 1);
    // iter_live also serves from the overlay.
    let live = a.iter_live().unwrap();
    assert_eq!(live.len(), 2);
}

#[test]
fn warmup_data_pages_makes_refcount_reads_cache_resident() {
    let (_dir, cache, a) = make_array_with_cache();
    let far_pba = (ENTRIES_PER_PAGE * 2) as u64;
    a.apply_deltas(vec![(7, pending(1, 100)), (far_pba, pending(2, 101))])
        .unwrap();
    let page_ids: Vec<PageId> = a
        .inner
        .lock()
        .page_table
        .iter()
        .copied()
        .filter(|pid| *pid != 0)
        .collect();
    for pid in &page_ids {
        cache.invalidate(*pid);
    }

    assert_eq!(a.warmup_data_pages().unwrap(), page_ids.len() as u64);
    let misses_after_warm = cache.stats().misses;
    assert_eq!(a.get(7).unwrap().rc, 1);
    assert_eq!(a.get(far_pba).unwrap().rc, 2);
    assert_eq!(cache.stats().misses, misses_after_warm);
}
