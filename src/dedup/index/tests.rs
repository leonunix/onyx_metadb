use super::*;
use crate::bfg::BFG_SIZE;
use crate::dedup::staging::slot_of;
use tempfile::TempDir;

fn make_index() -> (TempDir, DedupIndex) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pages");
    let page_store = Arc::new(PageStore::create(&path).unwrap());
    let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
    let idx = DedupIndex::create(page_store, page_cache, 64, 16, 0xDEAD, 0xBEEF, 4).unwrap();
    (dir, idx)
}

fn begin_grow(idx: &DedupIndex, buckets: u64, s1: u64, s2: u64) -> Result<()> {
    let guard = idx.ckpt_lock();
    idx.begin_grow(&guard, buckets, s1, s2)
}

/// Drain `bfg`'s slot the way the sync cycle does: prepare, write the fresh
/// pages, "publish", install, free what was superseded.
fn checkpoint(idx: &DedupIndex, bfg: Bfg) -> usize {
    checkpoint_on(idx, bfg, None)
}

fn checkpoint_on(idx: &DedupIndex, bfg: Bfg, pool: Option<&CheckpointPool>) -> usize {
    let guard = idx.ckpt_lock();
    let ckpt = idx
        .prepare_checkpoint(&guard, &[slot_of(bfg)], 1, pool)
        .unwrap();
    let n = ckpt.drained_entries();
    let mut sealed = Vec::new();
    ckpt.append_sealed_pages(&mut sealed);
    idx.page_store.write_sealed_page_runs(sealed).unwrap();
    let freed = idx.install_checkpoint(&guard, ckpt);
    idx.page_store.free_many(&freed, 0).unwrap();
    n
}

    fn h(byte: u8) -> Hash8 {
    let mut x = [0u8; 8];
    x.fill(byte);
    x
}

fn dv(byte: u8) -> DedupValue {
    let mut x = [0u8; 28];
    x[0] = byte;
    DedupValue(x)
}

#[test]
fn empty_get_short_circuits_at_l0() {
    let (_d, idx) = make_index();
    assert_eq!(idx.get(&h(0xAA)).unwrap(), None);
    assert_eq!(idx.tier_sizes().l0_distinct_fps, 0);
}

#[test]
fn put_then_get_round_trip() {
    let (_d, idx) = make_index();
    idx.put(h(0xAA), dv(7), 100).unwrap();
    assert_eq!(idx.get(&h(0xAA)).unwrap(), Some(dv(7)));
    // L0 + L1 populated.
    assert_eq!(idx.tier_sizes().l0_distinct_fps, 1);
    assert_eq!(idx.tier_sizes().l1_entries, 1);
}

#[test]
fn put_many_round_trips_and_keeps_last_duplicate() {
    let (_d, idx) = make_index();
    let mut timings = DedupPutStageTimings::default();
    idx.put_many_with_metrics(
        &[(h(0xAA), dv(1)), (h(0xBB), dv(2)), (h(0xAA), dv(3))],
        100,
        &mut timings,
    )
    .unwrap();
    assert_eq!(idx.get(&h(0xAA)).unwrap(), Some(dv(3)));
    assert_eq!(idx.get(&h(0xBB)).unwrap(), Some(dv(2)));
}

#[test]
fn delete_of_absent_hash_does_not_evict_fp_collision_sibling() {
    // Regression for db_proptest::db_vs_reference_with_reopens.
    // Two hashes with the same first 4 bytes share a slot of L1 (`fp_of`), and
    // any two may share one of L0. Deleting an *absent* hash must leave both
    // alone, or the live sibling is not found any more.
    let a = [0u8, 0, 0, 0, 0, 0, 0, 0];
    let b = [0u8, 0, 0, 0, 0, 0, 0, 1];
    assert_eq!(fp_of(&a), fp_of(&b), "test setup must collide");

    let (_d, idx) = make_index();
    idx.put(a, dv(0xAA), 100).unwrap();
    // `b` was never inserted; deleting it is a no-op at L3 and
    // must leave L0 / L1 entries for `a` intact.
    idx.delete(&b, 101).unwrap();
    assert_eq!(
        idx.get(&a).unwrap(),
        Some(dv(0xAA)),
        "fp-collision sibling must still be observable after no-op delete"
    );
}

#[test]
fn put_then_get_all_zero_hash_round_trips() {
    // Regression: the all-zero hash (`Hash8([0; 8])`) maps to fp_of() = 0,
    // and an all-zero DedupValue is a valid payload. Both must round-trip
    // through L0 (sketch) + L1 (cache) + L3 (cuckoo) get.
    let (_d, idx) = make_index();
    let zero_hash = [0u8; 8];
    let zero_value = DedupValue([0u8; 28]);
    idx.put(zero_hash, zero_value, 100).unwrap();
    assert_eq!(
        idx.get(&zero_hash).unwrap(),
        Some(zero_value),
        "all-zero hash + all-zero value must be observable post-put"
    );
    // Also validate via multi_get (fast path used by lookup_dedup_hits).
    let multi = idx.multi_get(&[zero_hash]).unwrap();
    assert_eq!(multi, vec![Some(zero_value)]);
}

#[test]
fn delete_removes_all_tiers() {
    let (_d, idx) = make_index();
    idx.put(h(0xAA), dv(7), 100).unwrap();
    idx.delete(&h(0xAA), 101).unwrap();
    assert_eq!(idx.get(&h(0xAA)).unwrap(), None);
    assert_eq!(idx.tier_sizes().l0_distinct_fps, 0);
    assert_eq!(idx.tier_sizes().l1_entries, 0);
}

#[test]
fn miss_does_not_warm_l1() {
    let (_d, idx) = make_index();
    idx.put(h(0xAA), dv(7), 100).unwrap();
    // Lookup a hash that isn't there: L0 will reject (fp differs),
    // L1 stays empty for it.
    assert_eq!(idx.get(&h(0xBB)).unwrap(), None);
    assert_eq!(idx.tier_sizes().l1_entries, 1, "only the one put hit L1");
}

#[test]
fn batched_multi_get_preserves_order() {
    let (_d, idx) = make_index();
    idx.put(h(1), dv(1), 100).unwrap();
    idx.put(h(2), dv(2), 101).unwrap();
    let got = idx.multi_get(&[h(2), h(99), h(1), h(2)]).unwrap();
    assert_eq!(got, vec![Some(dv(2)), None, Some(dv(1)), Some(dv(2))]);
}

#[test]
fn put_overwrites_value() {
    let (_d, idx) = make_index();
    idx.put(h(0xAA), dv(7), 100).unwrap();
    idx.put(h(0xAA), dv(9), 101).unwrap();
    assert_eq!(idx.get(&h(0xAA)).unwrap(), Some(dv(9)));
    assert_eq!(idx.approx_len(), 1);
}

#[test]
fn open_rebuilds_l0_but_l1_starts_cold() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pages");
    let meta_page_id;
    {
        let page_store = Arc::new(PageStore::create(&path).unwrap());
        let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
        let idx = DedupIndex::create(page_store, page_cache, 64, 16, 0xDEAD, 0xBEEF, 4)
            .unwrap();
        for i in 0..30u8 {
            idx.put(h(i), dv(i), (100 + i as u64) as Lsn).unwrap();
        }
        idx.write_maps_standalone().unwrap();
        meta_page_id = idx.meta_page_id();
    }
    let page_store = Arc::new(PageStore::open(&path).unwrap());
    let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
    let idx = DedupIndex::open(page_store, page_cache, meta_page_id, 16, 4).unwrap();
    // L0 fully restored.
    assert!(idx.tier_sizes().l0_distinct_fps >= 30);
    // L1 starts empty.
    assert_eq!(idx.tier_sizes().l1_entries, 0);
    // Lookups still work; fill L1 along the way.
    for i in 0..30u8 {
        assert_eq!(idx.get(&h(i)).unwrap(), Some(dv(i)));
    }
    assert!(idx.tier_sizes().l1_entries > 0);
}

#[test]
fn iter_yields_all_pairs_in_disk_order() {
    let (_d, idx) = make_index();
    for i in 0..20u8 {
        idx.put(h(i), dv(i), 100).unwrap();
    }
    let mut live = idx.iter().unwrap();
    live.sort_by_key(|(h, _)| h[0]);
    assert_eq!(live.len(), 20);
    for (i, (hash, value)) in live.iter().enumerate() {
        assert_eq!(*hash, h(i as u8));
        assert_eq!(*value, dv(i as u8));
    }
}

// ── online modulus resize (two-table migration) ──────────────

fn migrate_to_completion(idx: &DedupIndex) {
    let mut cursor = 0;
    let mut guard = 0;
    loop {
        let s = idx.migrate_step(cursor, 4, 1_000_000).unwrap();
        assert!(s.growing, "migrate_step must report growing until swap");
        cursor = s.next_page;
        guard += 1;
        assert!(guard < 100_000, "migration must terminate");
        if s.wrapped {
            break;
        }
    }
}

#[test]
fn grow_migrate_swap_preserves_all_entries() {
    let (_d, idx) = make_index(); // 64 buckets
    for i in 0..100u8 {
        idx.put(h(i), dv(i), 100 + i as u64).unwrap();
    }
    begin_grow(&idx, 256, 0x1111, 0x2222).unwrap();
    assert!(idx.is_growing());
    assert_eq!(idx.bucket_count(), 256);
    // Everything still visible, routed to OLD (NEW starts empty).
    for i in 0..100u8 {
        assert_eq!(idx.get(&h(i)).unwrap(), Some(dv(i)), "pre-migrate i={i}");
    }
    migrate_to_completion(&idx);
    for i in 0..100u8 {
        assert_eq!(idx.get(&h(i)).unwrap(), Some(dv(i)), "post-migrate i={i}");
    }
    // Swap to Single; OLD pages returned for the caller to free.
    let freed = idx.finish_swap_standalone().unwrap();
    assert!(!idx.is_growing());
    assert!(!freed.is_empty(), "OLD had allocated pages to reclaim");
    // All entries now served by NEW alone.
    for i in 0..100u8 {
        assert_eq!(idx.get(&h(i)).unwrap(), Some(dv(i)), "post-swap i={i}");
    }
    assert_eq!(idx.recount().unwrap(), 100);
}

#[test]
fn growing_reads_route_new_then_old() {
    let (_d, idx) = make_index();
    idx.put(h(1), dv(11), 100).unwrap(); // A → soon-OLD table
    begin_grow(&idx, 256, 7, 9).unwrap();
    idx.put(h(2), dv(22), 200).unwrap(); // B → NEW
    assert_eq!(idx.get(&h(1)).unwrap(), Some(dv(11)), "A resolves from OLD");
    assert_eq!(idx.get(&h(2)).unwrap(), Some(dv(22)), "B resolves from NEW");
    assert_eq!(
        idx.multi_get(&[h(1), h(2), h(3)]).unwrap(),
        vec![Some(dv(11)), Some(dv(22)), None]
    );
}

#[test]
fn growing_front_end_overwrite_beats_stale_old_copy() {
    let (_d, idx) = make_index();
    idx.put(h(1), dv(11), 100).unwrap();
    begin_grow(&idx, 256, 7, 9).unwrap();
    // Front-end writes a fresher value → NEW.
    idx.put(h(1), dv(99), 200).unwrap();
    assert_eq!(idx.get(&h(1)).unwrap(), Some(dv(99)));
    // Walker carries the stale OLD copy; put_if_absent must NOT clobber NEW.
    migrate_to_completion(&idx);
    assert_eq!(
        idx.get(&h(1)).unwrap(),
        Some(dv(99)),
        "fresher NEW value survives migration"
    );
    idx.finish_swap_standalone().unwrap();
    assert_eq!(idx.get(&h(1)).unwrap(), Some(dv(99)));
}

#[test]
fn delete_during_growing_removes_from_both_and_is_not_resurrected() {
    let (_d, idx) = make_index();
    idx.put(h(1), dv(11), 100).unwrap();
    begin_grow(&idx, 256, 7, 9).unwrap();
    idx.delete(&h(1), 200).unwrap();
    assert_eq!(idx.get(&h(1)).unwrap(), None, "deleted while growing");
    // Migration re-reads OLD (entry already cleared) → skip; no resurrection.
    migrate_to_completion(&idx);
    assert_eq!(idx.get(&h(1)).unwrap(), None, "walker must not resurrect");
    idx.finish_swap_standalone().unwrap();
    assert_eq!(idx.get(&h(1)).unwrap(), None);
}

#[test]
fn growing_reads_correct_before_and_after_off_gate_l0_reseed() {
    // Issue C fix: `begin_grow` no longer walks OLD to reseed L0 under the
    // apply gate (that walk was the multi-second commit stall / fio 断流).
    // It keeps the pre-grow sketch instead, and `reseed_l0_after_grow` runs
    // OFF the gate. Reads must stay correct across all three sub-states.
    let (_d, idx) = make_index(); // 64 buckets → L0 capacity 256
    for i in 0..200u8 {
        idx.put(h(i), dv(i), 100 + i as u64).unwrap();
    }
    // Big NEW so post-grow inserts never saturate the TABLE; the point is to
    // saturate the retained OLD-sized SKETCH, not the table.
    begin_grow(&idx, 4096, 7, 9).unwrap();
    // (1) Immediately after begin_grow — retained sketch still covers OLD.
    for i in 0..200u8 {
        assert_eq!(idx.get(&h(i)).unwrap(), Some(dv(i)), "post-begin i={i}");
    }
    // (2) Front-end inserts into NEW push the retained (256-cap) sketch past
    //     saturation → contains()==true. A cuckoo FILTER never false-
    //     negatives, so every entry (OLD + NEW) must still be found.
    for i in 200..255u8 {
        idx.put(h(i), dv(i), 300 + i as u64).unwrap();
    }
    for i in 0..255u8 {
        assert_eq!(idx.get(&h(i)).unwrap(), Some(dv(i)), "pre-reseed i={i}");
    }
    // (3) Off-gate reseed installs a NEW-capacity sketch; reads still exact.
    idx.reseed_l0_after_grow().unwrap();
    for i in 0..255u8 {
        assert_eq!(idx.get(&h(i)).unwrap(), Some(dv(i)), "post-reseed i={i}");
    }
    // And the migration still completes + swaps cleanly on top of it.
    migrate_to_completion(&idx);
    idx.finish_swap_standalone().unwrap();
    for i in 0..255u8 {
        assert_eq!(idx.get(&h(i)).unwrap(), Some(dv(i)), "post-swap i={i}");
    }
}

#[test]
fn concurrent_front_end_and_migration_never_loses_entries() {
    // Stress the migration races under real threads: readers must ALWAYS
    // see every live entry (no drop / no error) while the walker migrates
    // and a writer overwrites concurrently; no duplicate/resurrection.
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    let (_d, idx) = make_index(); // 64 buckets → 3 OLD pages
    let idx = Arc::new(idx);
    for i in 0..200u8 {
        idx.put(h(i), dv(i), 100 + i as u64).unwrap();
    }
    begin_grow(&idx, 1024, 7, 9).unwrap(); // 16× → ample headroom, no saturation

    let stop = Arc::new(AtomicBool::new(false));
    let read_errors = Arc::new(AtomicU64::new(0));
    let read_none = Arc::new(AtomicU64::new(0));

    let readers: Vec<_> = (0..4)
        .map(|_| {
            let idx = idx.clone();
            let stop = stop.clone();
            let re = read_errors.clone();
            let rn = read_none.clone();
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    for i in 0..200u8 {
                        match idx.get(&h(i)) {
                            Ok(Some(_)) => {}
                            Ok(None) => {
                                rn.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(_) => {
                                re.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
            })
        })
        .collect();

    let writer = {
        let idx = idx.clone();
        let stop = stop.clone();
        std::thread::spawn(move || {
            let mut round = 0u64;
            while !stop.load(Ordering::Relaxed) {
                for i in 0..200u8 {
                    // Overwrite with a fresh value (fresh-wins path).
                    idx.put(h(i), dv(i.wrapping_add(1)), 5000 + round).unwrap();
                }
                round += 1;
            }
        })
    };

    // Drive the migration to completion concurrently with reads + writes.
    let mut cursor = 0usize;
    let mut guard = 0;
    loop {
        let s = idx.migrate_step(cursor, 1, 9000).unwrap();
        cursor = s.next_page;
        guard += 1;
        assert!(guard < 1_000_000);
        if s.wrapped {
            break;
        }
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    for r in readers {
        r.join().unwrap();
    }

    assert_eq!(
        read_errors.load(Ordering::Relaxed),
        0,
        "no get may error during migration"
    );
    assert_eq!(
        read_none.load(Ordering::Relaxed),
        0,
        "no live entry may momentarily read as None during migration (dropped entry)"
    );

    idx.finish_swap_standalone().unwrap();
    for i in 0..200u8 {
        assert!(idx.get(&h(i)).unwrap().is_some(), "post-swap i={i}");
    }
    assert_eq!(
        idx.recount().unwrap(),
        200,
        "no duplicate / no loss after swap"
    );
}

#[test]
fn open_growing_resumes_and_completes_migration() {
    // Crash-recovery of a mid-resize database: persist BOTH cuckoo metas
    // (Growing), reopen via `open_growing`, and confirm the migration
    // resumes and completes without losing any entry.
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pages");
    let (new_pid, old_pid);
    {
        let page_store = Arc::new(PageStore::create(&path).unwrap());
        let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
        let idx =
            DedupIndex::create(page_store, page_cache, 64, 16, 0xAA, 0xBB, 4).unwrap();
        for i in 0..80u8 {
            idx.put(h(i), dv(i), 100 + i as u64).unwrap();
        }
        begin_grow(&idx, 256, 0xCC, 0xDD).unwrap();
        // Partially migrate, then persist both tables' metas (mid-resize).
        idx.migrate_step(0, 1, 1000).unwrap();
        idx.write_maps_standalone().unwrap();
        new_pid = idx.meta_page_id();
        old_pid = idx.old_meta_page_id().expect("growing → OLD head present");
    }
    // Reopen mid-resize from the two persisted heads.
    let page_store = Arc::new(PageStore::open(&path).unwrap());
    let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
    let idx = DedupIndex::open_growing(page_store, page_cache, new_pid, old_pid, 16, 4)
        .unwrap();
    assert!(idx.is_growing(), "reopen resumes Growing");
    assert_eq!(idx.bucket_count(), 256);
    for i in 0..80u8 {
        assert_eq!(idx.get(&h(i)).unwrap(), Some(dv(i)), "resume visible i={i}");
    }
    // Finish the migration and swap to Single.
    migrate_to_completion(&idx);
    for i in 0..80u8 {
        assert_eq!(idx.get(&h(i)).unwrap(), Some(dv(i)), "post-resume i={i}");
    }
    idx.finish_swap_standalone().unwrap();
    assert!(!idx.is_growing());
    for i in 0..80u8 {
        assert_eq!(idx.get(&h(i)).unwrap(), Some(dv(i)), "post-swap i={i}");
    }
    assert_eq!(idx.recount().unwrap(), 80);
}

#[test]
fn begin_grow_rejects_smaller_or_concurrent() {
    let (_d, idx) = make_index(); // 64
    assert!(
        begin_grow(&idx, 64, 1, 2).is_err(),
        "must exceed current modulus"
    );
    assert!(begin_grow(&idx, 32, 1, 2).is_err());
    begin_grow(&idx, 256, 1, 2).unwrap();
    assert!(
        begin_grow(&idx, 1024, 1, 2).is_err(),
        "no second concurrent resize"
    );
}

#[test]
fn staged_put_visible_before_and_after_checkpoint() {
    let (_d, idx) = make_index();
    idx.stage_put(3, h(0xAA), dv(7), 100).unwrap();
    assert_eq!(idx.get(&h(0xAA)).unwrap(), Some(dv(7)));
    assert_eq!(idx.multi_get(&[h(0xAA)]).unwrap(), vec![Some(dv(7))]);
    assert_eq!(idx.staging_len(), 1);
    assert_eq!(checkpoint(&idx, 3), 1);
    assert_eq!(idx.staging_len(), 0);
    assert_eq!(idx.get(&h(0xAA)).unwrap(), Some(dv(7)));
}

#[test]
fn staged_delete_tombstones_a_checkpointed_entry() {
    let (_d, idx) = make_index();
    idx.stage_put(3, h(0xAA), dv(7), 100).unwrap();
    checkpoint(&idx, 3);
    idx.stage_delete(4, &h(0xAA), 101).unwrap();
    assert_eq!(idx.get(&h(0xAA)).unwrap(), None);
    assert_eq!(idx.multi_get(&[h(0xAA)]).unwrap(), vec![None]);
    checkpoint(&idx, 4);
    assert_eq!(idx.get(&h(0xAA)).unwrap(), None);
    assert_eq!(idx.recount().unwrap(), 0);
}

#[test]
fn checkpoint_drains_only_its_slot() {
    let (_d, idx) = make_index();
    idx.stage_put(3, h(1), dv(1), 100).unwrap();
    idx.stage_put(4, h(2), dv(2), 200).unwrap();
    assert_eq!(checkpoint(&idx, 3), 1);
    assert_eq!(idx.staging_slot_len(slot_of(4)), 1);
    assert_eq!(idx.recount().unwrap(), 1, "only BFG 3 reached the table");
    assert_eq!(idx.get(&h(2)).unwrap(), Some(dv(2)), "BFG 4 still visible staged");
    checkpoint(&idx, 4);
    assert_eq!(idx.recount().unwrap(), 2);
}

/// The checkpoint reads its table pages on the pool or on the calling thread;
/// both end with the same table.
#[test]
fn a_pooled_checkpoint_equals_a_serial_one() {
    let table = |pool: Option<&CheckpointPool>| {
        let dir = TempDir::new().unwrap();
        let page_store = Arc::new(PageStore::create(dir.path().join("pages")).unwrap());
        let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
        let idx = DedupIndex::create(page_store, page_cache, 2048, 16, 1, 2, 4).unwrap();
        let hash = |i: u64| -> Hash8 { i.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_be_bytes() };
        for i in 0..3000u64 {
            idx.stage_put(1, hash(i), dv(i as u8), 100 + i).unwrap();
        }
        assert_eq!(checkpoint_on(&idx, 1, pool), 3000);
        for i in 0..3000u64 {
            if i % 3 == 0 {
                idx.stage_delete(2, &hash(i), 5000 + i).unwrap();
            } else if i % 3 == 1 {
                idx.stage_put(2, hash(i), dv(i as u8 ^ 0xff), 5000 + i)
                    .unwrap();
            }
        }
        checkpoint_on(&idx, 2, pool);
        let mut got = idx.iter().unwrap();
        got.sort_by_key(|(hash, _)| *hash);
        got
    };
    let serial = table(None);
    let pool = CheckpointPool::new(4).expect("pool builds in tests");
    assert_eq!(serial.len(), 2000);
    assert_eq!(table(Some(&pool)), serial);
}

#[test]
fn staged_iter_includes_undrained_entries() {
    let (_d, idx) = make_index();
    idx.stage_put(1, h(1), dv(1), 100).unwrap();
    checkpoint(&idx, 1);
    idx.stage_put(2, h(2), dv(2), 101).unwrap();
    idx.stage_delete(2, &h(1), 102).unwrap();
    let mut got = idx.iter().unwrap();
    got.sort_by_key(|(hh, _)| hh[0]);
    assert_eq!(got, vec![(h(2), dv(2))]);
}

#[test]
fn checkpoint_never_rewrites_a_published_page() {
    let (_d, idx) = make_index();
    for i in 0..40u8 {
        idx.stage_put(1, h(i), dv(i), 100 + i as u64).unwrap();
    }
    checkpoint(&idx, 1);
    let published: std::collections::HashSet<PageId> =
        idx.referenced_page_ids().into_iter().collect();
    for i in 0..40u8 {
        idx.stage_put(2, h(i), dv(i.wrapping_add(1)), 200 + i as u64).unwrap();
    }
    let guard = idx.ckpt_lock();
    let ckpt = idx.prepare_checkpoint(&guard, &[slot_of(2)], 2, None).unwrap();
    let mut sealed = Vec::new();
    ckpt.append_sealed_pages(&mut sealed);
    assert!(!sealed.is_empty());
    for (pid, _) in &sealed {
        assert!(!published.contains(pid), "checkpoint wrote published pid {pid}");
    }
    assert_ne!(ckpt.new_root(), idx.meta_page_id());
    idx.abort_checkpoint(&guard, ckpt);
}

#[test]
fn unpublished_checkpoint_leaves_the_durable_table_unchanged() {
    // "Crash" after the checkpoint's pages were written but before its root
    // was published: reopening at the published root sees the old state.
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pages");
    let published_root;
    {
        let page_store = Arc::new(PageStore::create(&path).unwrap());
        let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
        let idx = DedupIndex::create(page_store, page_cache, 64, 16, 1, 2, 4).unwrap();
        idx.stage_put(1, h(1), dv(1), 100).unwrap();
        checkpoint(&idx, 1);
        published_root = idx.meta_page_id();
        idx.stage_put(2, h(2), dv(2), 200).unwrap();
        idx.stage_delete(2, &h(1), 201).unwrap();
        let guard = idx.ckpt_lock();
        let ckpt = idx.prepare_checkpoint(&guard, &[slot_of(2)], 2, None).unwrap();
        let mut sealed = Vec::new();
        ckpt.append_sealed_pages(&mut sealed);
        idx.page_store.write_sealed_page_runs(sealed).unwrap();
        idx.page_store.sync().unwrap();
        // no publish, no install
        std::mem::forget(ckpt);
    }
    let page_store = Arc::new(PageStore::open(&path).unwrap());
    let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
    let idx = DedupIndex::open(page_store, page_cache, published_root, 16, 4).unwrap();
    assert_eq!(idx.get(&h(1)).unwrap(), Some(dv(1)));
    assert_eq!(idx.get(&h(2)).unwrap(), None);
}

#[test]
fn published_checkpoint_reopens_exactly() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pages");
    let root;
    let mut model: HashMap<Hash8, DedupValue> = HashMap::new();
    {
        let page_store = Arc::new(PageStore::create(&path).unwrap());
        let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
        let idx = DedupIndex::create(page_store, page_cache, 256, 16, 1, 2, 4).unwrap();
        for bfg in 1..=6u64 {
            for i in 0..50u8 {
                let hash = h(i.wrapping_mul(bfg as u8 + 3));
                if (i as u64 + bfg) % 3 == 0 {
                    idx.stage_delete(bfg, &hash, bfg * 1000 + i as u64).unwrap();
                    model.remove(&hash);
                } else {
                    idx.stage_put(bfg, hash, dv(i ^ bfg as u8), bfg * 1000 + i as u64)
                        .unwrap();
                    model.insert(hash, dv(i ^ bfg as u8));
                }
            }
            checkpoint(&idx, bfg);
        }
        root = idx.meta_page_id();
        idx.page_store.sync().unwrap();
    }
    let page_store = Arc::new(PageStore::open(&path).unwrap());
    let page_cache = Arc::new(PageCache::new(page_store.clone(), 16 * 1024 * 1024));
    let idx = DedupIndex::open(page_store, page_cache, root, 16, 4).unwrap();
    let got: HashMap<Hash8, DedupValue> = idx.iter().unwrap().into_iter().collect();
    assert_eq!(got, model);
}

#[test]
fn growing_checkpoint_deletes_from_both_tables() {
    let (_d, idx) = make_index();
    idx.put(h(1), dv(11), 100).unwrap();
    idx.put(h(2), dv(22), 100).unwrap();
    begin_grow(&idx, 256, 7, 9).unwrap();
    idx.stage_delete(1, &h(1), 200).unwrap();
    idx.stage_put(1, h(3), dv(33), 201).unwrap();
    checkpoint(&idx, 1);
    assert_eq!(idx.get(&h(1)).unwrap(), None);
    let mut cursor = 0;
    loop {
        let s = idx.migrate_step(cursor, 4, 300).unwrap();
        cursor = s.next_page;
        if s.wrapped {
            break;
        }
    }
    assert!(idx.finish_swap(&idx.ckpt_lock()).is_err(), "walker copies unpublished");
    checkpoint(&idx, 2);
    idx.finish_swap(&idx.ckpt_lock()).unwrap();
    assert_eq!(idx.get(&h(1)).unwrap(), None);
    assert_eq!(idx.get(&h(2)).unwrap(), Some(dv(22)));
    assert_eq!(idx.get(&h(3)).unwrap(), Some(dv(33)));
    assert_eq!(idx.recount().unwrap(), 2);
}

#[test]
fn slot_index_wraps_the_bfg_ring() {
    assert_eq!(slot_of(BFG_SIZE as u64 + 2), 2);
}

/// The threaded walk returns exactly the logical index `iter` returns: more
/// data pages than one walk batch, mid-resize (a NEW value must hide the OLD
/// table's copy of the same hash), and with staged puts and deletes on top.
#[test]
fn for_each_parallel_visits_exactly_what_iter_returns() {
    let dir = TempDir::new().unwrap();
    let ps = Arc::new(PageStore::create(dir.path().join("pages")).unwrap());
    let pc = Arc::new(PageCache::new(ps.clone(), 16 << 20));
    let idx = DedupIndex::create(ps, pc, 20_000, 16, 1, 2, 4).unwrap();
    let hash = |n: u64| n.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes();
    let check = |what: &str| {
        let want: HashMap<Hash8, DedupValue> = idx.iter().unwrap().into_iter().collect();
        for threads in [1, 6] {
            let got = parking_lot::Mutex::new(HashMap::new());
            idx.for_each_parallel(threads, |hash, value| {
                assert_eq!(got.lock().insert(hash, value), None, "{what}: visited twice");
                Ok(())
            })
            .unwrap();
            assert_eq!(got.into_inner(), want, "{what}, {threads} threads");
        }
        want.len()
    };
    assert_eq!(check("empty"), 0);
    for n in 0..5_000 {
        idx.put(hash(n), dv(1), 1).unwrap();
    }
    assert_eq!(check("one table"), 5_000);
    begin_grow(&idx, 40_000, 3, 4).unwrap();
    for n in 4_900..5_100 {
        idx.put(hash(n), dv(2), 2).unwrap();
    }
    assert_eq!(check("growing"), 5_100);
    idx.migrate_step(3, 20, 3).unwrap();
    assert_eq!(check("partly copied"), 5_100);
    idx.stage_put(1, hash(0), dv(3), 10).unwrap();
    idx.stage_delete(1, &hash(1), 11).unwrap();
    idx.stage_put(1, hash(9_999), dv(4), 12).unwrap();
    assert_eq!(check("staged"), 5_100);
}

/// A lap over the steps shows every checkpointed entry once; what was staged
/// since shows up after the next checkpoint.
#[test]
fn lap_steps_visit_the_checkpointed_table_once() {
    let dir = TempDir::new().unwrap();
    let ps = Arc::new(PageStore::create(dir.path().join("pages")).unwrap());
    let pc = Arc::new(PageCache::new(ps.clone(), 16 << 20));
    let idx = DedupIndex::create(ps, pc, 20_000, 16, 1, 2, 4).unwrap();
    let hash = |n: u64| n.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes();
    let lap = || {
        let mut seen = HashMap::new();
        for step in 0..idx.lap_steps() {
            idx.visit_lap_step(step, |hash, value| {
                assert_eq!(seen.insert(hash, value), None, "visited twice");
            })
            .unwrap();
        }
        seen
    };
    assert!(idx.lap_steps() > 1, "more pages than one step");
    for n in 0..5_000 {
        idx.stage_put(1, hash(n), dv(1), n).unwrap();
    }
    assert!(lap().is_empty());
    checkpoint(&idx, 1);
    let published: HashMap<_, _> = idx.iter().unwrap().into_iter().collect();
    assert_eq!(published.len(), 5_000);
    assert_eq!(lap(), published);
    idx.stage_put(2, hash(0), dv(2), 6_000).unwrap();
    idx.stage_delete(2, &hash(1), 6_001).unwrap();
    assert_eq!(lap(), published);
    checkpoint(&idx, 2);
    assert_eq!(lap(), idx.iter().unwrap().into_iter().collect());
}

#[test]
fn has_room_stops_before_the_table_starts_dropping_puts() {
    let (_dir, idx) = make_index();
    let slots = idx.bucket_count() * ENTRIES_PER_BUCKET as u64;
    let mut stored = 0u64;
    while idx.has_room() {
        idx.stage_put(1, stored.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes(), dv(1), stored)
            .unwrap();
        stored += 1;
    }
    assert!((slots * 4 / 5..slots).contains(&stored), "{stored} of {slots}");
    checkpoint(&idx, 1);
    assert_eq!(idx.recount().unwrap(), stored, "none dropped");
    assert!(!idx.has_room());

    // The count is not stored: a reopened index has to find out how full it is.
    let (pages, root) = (idx.page_store.clone(), idx.meta_page_id());
    let cache = Arc::new(PageCache::new(pages.clone(), 16 << 20));
    let idx = DedupIndex::open(pages, cache, root, 16, 4).unwrap();
    assert_eq!(idx.approx_len(), stored);
    assert!(!idx.has_room());

    idx.stage_delete(2, &0u64.to_be_bytes(), stored).unwrap();
    checkpoint(&idx, 2);
    assert!(idx.has_room());
}

/// While the table grows an entry is in both for a while. Counted twice, a table that is
/// getting room looks full.
#[test]
fn a_growing_table_counts_an_entry_once() {
    let (_dir, idx) = make_index();
    let mut stored = 0u64;
    let put = |n: u64| {
        idx.stage_put(1, n.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes(), dv(1), n).unwrap();
    };
    while idx.has_room() {
        put(stored);
        stored += 1;
    }
    checkpoint(&idx, 1);
    begin_grow(&idx, idx.bucket_count() * 3 / 2, 3, 4).unwrap();
    let mut page = 0;
    loop {
        let counted = idx.approx_len();
        assert!(counted.abs_diff(stored) <= stored / 50, "{counted} of {stored} at page {page}");
        assert!(idx.has_room());
        assert_eq!(idx.tier_sizes().entries, counted);
        // Also new ones, which only the new table has.
        put(stored);
        stored += 1;
        checkpoint(&idx, 1);
        let step = idx.migrate_step(page, 7, 9).unwrap();
        assert_eq!(step.dropped, 0);
        page = step.next_page;
        if step.wrapped {
            break;
        }
    }
    assert_eq!(idx.approx_len(), stored);
    idx.finish_swap_standalone().unwrap();
    assert_eq!((idx.approx_len(), idx.recount().unwrap()), (stored, stored));
}

/// A walk finds how far the copying had come, and it goes on from there; pages
/// copied behind the first one with something left do not count.
#[test]
fn copying_goes_on_where_a_walk_found_the_first_entry_left() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pages");
    let hash = |n: u64| n.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes();
    let entries = 50_000;
    let batch = WALK_BATCH_PAGES;
    let reopen = |heads: (PageId, PageId)| {
        let ps = Arc::new(PageStore::open(&path).unwrap());
        let pc = Arc::new(PageCache::new(ps.clone(), 64 << 20));
        DedupIndex::open_growing(ps, pc, heads.0, heads.1, 16, 4).unwrap()
    };
    let heads = |idx: &DedupIndex| {
        idx.write_maps_standalone().unwrap();
        (idx.meta_page_id(), idx.old_meta_page_id().unwrap())
    };
    let walk = |idx: &DedupIndex| idx.for_each_parallel(4, |_, _| Ok(())).unwrap();

    let ps = Arc::new(PageStore::create(&path).unwrap());
    let pc = Arc::new(PageCache::new(ps.clone(), 64 << 20));
    let idx = DedupIndex::create(ps, pc, 28 * 4 * batch as u64, 16, 1, 2, 4).unwrap();
    for n in 0..entries {
        idx.put(hash(n), dv(n as u8), 1).unwrap();
    }
    begin_grow(&idx, 28 * 8 * batch as u64, 1, 2).unwrap();
    walk(&idx);
    assert_eq!(idx.migrate_step(0, 1, 2).unwrap().next_page, 1, "nothing copied, so from the start");
    // All of batch 0, a part of batch 1, all of batch 2.
    idx.migrate_step(1, batch + 9, 2).unwrap();
    idx.migrate_step(2 * batch, batch, 2).unwrap();
    let at = heads(&idx);
    drop(idx);

    let idx = reopen(at);
    let cold = idx.migrate_step(0, 1, 3).unwrap();
    assert_eq!((cold.next_page, cold.inserted), (1, 0), "without a walk it starts over");
    walk(&idx);
    let step = idx.migrate_step(0, 20, 3).unwrap();
    assert_eq!((step.next_page, step.wrapped), (batch + 20, false), "after the pages that are done");
    assert!(step.already_present > 0 && step.inserted > 0);
    // The rest, up to the end; the lap counts as a whole one.
    let step = idx.migrate_step(step.next_page, 4 * batch, 3).unwrap();
    assert!(step.wrapped && step.inserted > 0);
    let at = heads(&idx);
    drop(idx);

    let idx = reopen(at);
    walk(&idx);
    let step = idx.migrate_step(0, 1, 4).unwrap();
    assert!(step.wrapped && step.inserted == 0 && step.already_present == 0, "nothing is left");
    idx.finish_swap_standalone().unwrap();
    assert_eq!(idx.recount().unwrap(), entries);
    for n in 0..entries {
        assert_eq!(idx.get(&hash(n)).unwrap(), Some(dv(n as u8)));
    }
    // The next growth has everything to copy again.
    begin_grow(&idx, 28 * 16 * batch as u64, 1, 2).unwrap();
    let step = idx.migrate_step(0, 1, 5).unwrap();
    assert!(step.next_page == 1 && step.inserted > 0);
}
