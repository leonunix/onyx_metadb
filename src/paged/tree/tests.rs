use super::*;
use crate::config::PAGE_SIZE;
use crate::paged::format::SLOT_SHIFT;
use tempfile::TempDir;

fn mk_store() -> (TempDir, Arc<PageStore>) {
    let dir = TempDir::new().unwrap();
    let ps = Arc::new(PageStore::create(dir.path().join("p.onyx_meta")).unwrap());
    (dir, ps)
}

fn v(n: u8) -> L2pValue {
    crate::testing::l2p_value(n.into())
}

#[test]
fn a_tree_starts_at_level_one_and_grows() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    assert_eq!(t.root_level(), 1);
    assert_eq!(t.insert(5, v(1)).unwrap(), None);
    assert_eq!(t.insert(256 * 128 - 1, v(2)).unwrap(), None);
    assert_eq!(t.root_level(), 1);
    assert_eq!(t.insert(256 * 128, v(42)).unwrap(), None);
    assert_eq!(t.root_level(), 2);
    assert_eq!(t.get(256 * 128).unwrap(), Some(v(42)));
    assert_eq!(t.get(256 * 128 - 1).unwrap(), Some(v(2)));
    assert_eq!(t.get(5).unwrap(), Some(v(1)));
}

#[test]
fn insert_far_lba_grows_multiple_levels() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    // leaf_idx needs ~17 bits → level 3 (covers 24 bits of leaf_idx).
    let far = 200_000u64 << SLOT_SHIFT;
    t.insert(far, v(9)).unwrap();
    assert!(t.root_level() >= 3);
    assert_eq!(t.get(far).unwrap(), Some(v(9)));
}

#[test]
fn overwrite_returns_previous_value() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    assert_eq!(t.insert(17, v(1)).unwrap(), None);
    assert_eq!(t.insert(17, v(2)).unwrap(), Some(v(1)));
    assert_eq!(t.get(17).unwrap(), Some(v(2)));
}

#[test]
fn delete_missing_key_is_noop() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    assert_eq!(t.delete(42).unwrap(), None);
    t.insert(10, v(1)).unwrap();
    // 10 is in a different leaf bit than 42 but same leaf pre-growth.
    assert_eq!(t.delete(42).unwrap(), None);
    assert_eq!(t.get(10).unwrap(), Some(v(1)));
}

#[test]
fn delete_returns_and_removes_value() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    t.insert(3, v(7)).unwrap();
    t.insert(4, v(8)).unwrap();
    assert_eq!(t.delete(3).unwrap(), Some(v(7)));
    assert_eq!(t.get(3).unwrap(), None);
    assert_eq!(t.get(4).unwrap(), Some(v(8)));
}

#[test]
fn delete_empties_leaf_then_parent() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps.clone()).unwrap();
    // Force level 2+: two distant LBAs.
    let a = 0u64;
    let b = 1_000_000u64;
    t.insert(a, v(1)).unwrap();
    t.insert(b, v(2)).unwrap();
    let lvl_before = t.root_level();
    assert!(lvl_before >= 2);

    t.flush().unwrap();
    let free_before = ps.free_list_len();
    // Deleting `b` should empty its sub-tree and free its leaf +
    // ancestors up to (but not including) the root.
    assert_eq!(t.delete(b).unwrap(), Some(v(2)));
    t.flush().unwrap();
    // PagedL2p::flush ran tree.checkpoint_committed which deferred the
    // physical free; drain reclaim before asserting.
    ps.try_reclaim().unwrap();
    // At least some pages should have been freed (leaf plus any
    // dedicated index pages on b's path).
    assert!(ps.free_list_len() > free_before);

    // `a` remains.
    assert_eq!(t.get(a).unwrap(), Some(v(1)));
    // `b` is gone.
    assert_eq!(t.get(b).unwrap(), None);
}

#[test]
fn flush_persists_state_across_reopen() {
    let (_d, ps) = mk_store();
    let root_pid;
    let next_gen;
    {
        let mut t = PagedL2p::create(ps.clone()).unwrap();
        t.insert(1, v(11)).unwrap();
        t.insert(500_000, v(22)).unwrap();
        t.flush().unwrap();
        root_pid = t.root();
        next_gen = 100;
    }
    let mut t = PagedL2p::open(ps, root_pid, next_gen).unwrap();
    assert_eq!(t.get(1).unwrap(), Some(v(11)));
    assert_eq!(t.get(500_000).unwrap(), Some(v(22)));
    assert_eq!(t.get(999).unwrap(), None);
}

#[test]
fn flush_and_reads_do_not_leave_private_clean_pages_resident() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    for i in 0..1024u64 {
        t.insert(i * 1024, v((i % 255) as u8)).unwrap();
    }
    assert!(t.cached_pages_for_test() > 0);
    t.flush().unwrap();
    assert_eq!(t.cached_pages_for_test(), 0);

    for i in 0..256u64 {
        let _ = t.get(i * 1024).unwrap();
        assert_eq!(t.cached_pages_for_test(), 0);
    }
}

#[test]
fn checkpoint_protected_private_pages_cow_before_mutation() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps.clone()).unwrap();

    let key = 300u64;
    t.insert(key, v(1)).unwrap();
    t.flush().unwrap();

    // Create a new private root/leaf path, then sample it for a
    // checkpoint without installing the checkpoint yet. This mirrors the
    // production window where checkpoint IO runs outside the apply gate.
    t.insert(key, v(2)).unwrap();
    let checkpoint = t.begin_checkpoint();
    let snap_root = checkpoint.root;
    let flushed = checkpoint.write_dirty_pages(1).unwrap();
    let mut sealed_pages = Vec::new();
    flushed.append_sealed_pages(&mut sealed_pages);
    ps.write_sealed_page_runs(sealed_pages).unwrap();

    // Mutating the same key after begin_checkpoint must not edit the
    // checkpoint-sampled private pages in place. Otherwise the manifest
    // would later publish a root whose contents are newer than its WAL
    // checkpoint boundary.
    t.insert(key, v(3)).unwrap();

    assert_eq!(t.get(key).unwrap(), Some(v(3)));
    assert_eq!(t.get_at(snap_root, key).unwrap(), Some(v(2)));
}

#[test]
fn range_scan_returns_sorted_hits_within_bounds() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    for k in [1u64, 5, 200, 500, 10_000, 1_000_000] {
        t.insert(k, v((k % 255) as u8)).unwrap();
    }
    let got: Vec<u64> = t.range(5..=500).unwrap().map(|r| r.unwrap().0).collect();
    assert_eq!(got, vec![5, 200, 500]);

    let got_all: Vec<u64> = t.range(..).unwrap().map(|r| r.unwrap().0).collect();
    assert_eq!(got_all, vec![1, 5, 200, 500, 10_000, 1_000_000]);

    let got_hi: Vec<u64> = t.range(600..).unwrap().map(|r| r.unwrap().0).collect();
    assert_eq!(got_hi, vec![10_000, 1_000_000]);
}

#[test]
fn growth_caps_at_max_level() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    let max_lba = tree_lbas(MAX_INDEX_LEVEL) - 1;
    t.insert(max_lba, v(1)).unwrap();
    assert_eq!(t.root_level(), 4);
    assert_eq!(t.get(max_lba).unwrap(), Some(v(1)));

    // One past that (requires level 5) must refuse.
    assert!(t.insert(max_lba + 1, v(2)).is_err());
}

#[test]
fn many_inserts_deletes_preserve_invariants() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    // Interleave hot leaves across levels.
    let keys: Vec<u64> = (0..512u64).map(|i| i * 2000).collect();
    for (i, k) in keys.iter().enumerate() {
        t.insert(*k, v(i as u8)).unwrap();
    }
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(t.get(*k).unwrap(), Some(v(i as u8)), "key {k}");
    }
    for k in &keys {
        t.delete(*k).unwrap();
    }
    for k in &keys {
        assert_eq!(t.get(*k).unwrap(), None, "key {k} not deleted");
    }
}

#[test]
fn range_stream_matches_range() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    for (i, k) in [3u64, 10, 57, 200, 2048, 50_000].iter().enumerate() {
        t.insert(*k, v(i as u8)).unwrap();
    }
    let via_range: Vec<_> = t.range(..).unwrap().collect::<Result<Vec<_>>>().unwrap();
    let via_stream: Vec<_> = t
        .range_stream(..)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(via_range, via_stream);
    // Non-empty sanity.
    assert_eq!(via_stream.len(), 6);
}

// -------- warmup_index_pages ---------------------------------------

fn mk_tree_with_pin(pin_pages: u64) -> (TempDir, PagedL2p) {
    let dir = TempDir::new().unwrap();
    let ps = Arc::new(PageStore::create(dir.path().join("p.onyx_meta")).unwrap());
    let cache = Arc::new(PageCache::new_with_pin_budget(
        ps.clone(),
        64 * PAGE_SIZE as u64,
        pin_pages * PAGE_SIZE as u64,
    ));
    let tree = PagedL2p::create_with_cache(ps, cache, L2pKeys::WHOLE, 1).unwrap();
    (dir, tree)
}

#[test]
fn warmup_pins_all_index_pages_in_small_tree() {
    let (_d, mut t) = mk_tree_with_pin(64);
    // Force growth to level 2 by spreading inserts across >256 slots.
    for i in 0..300u64 {
        t.insert(i << GROUP_SHIFT, v((i & 0xff) as u8)).unwrap();
    }
    assert!(t.root_level() >= 2);
    // Warmup reads through the shared page cache, which only sees
    // content that has been flushed to disk. Real callers (Db::open)
    // run warmup after WAL replay + flush, so this mirrors the
    // production sequence.
    t.flush().unwrap();
    t.checkpoint_committed(1000).unwrap();
    let stats = t.warmup_index_pages().unwrap();
    assert!(!stats.skipped_budget);
    // The root and the five level-1 pages 300 groups need.
    assert_eq!(stats.pages_pinned, 1 + 300_u64.div_ceil(64));
    assert_eq!(t.buf.page_cache().pinned_pages(), stats.pages_pinned,);
}

#[test]
fn warmup_all_pages_populates_leaves_for_cold_reads() {
    let dir = TempDir::new().unwrap();
    let page_store = Arc::new(PageStore::create(dir.path().join("warm-all.pages")).unwrap());
    let build_cache = Arc::new(PageCache::new(page_store.clone(), 64 * PAGE_SIZE as u64));
    let mut tree = PagedL2p::create_with_cache(page_store.clone(), build_cache, L2pKeys::WHOLE, 1).unwrap();
    let lbas = [0, 1 << GROUP_SHIFT, 2 << GROUP_SHIFT, 3 << GROUP_SHIFT];
    for (idx, lba) in lbas.into_iter().enumerate() {
        tree.insert(lba, v(idx as u8)).unwrap();
    }
    tree.flush().unwrap();

    let cold_cache = Arc::new(PageCache::new(page_store.clone(), 64 * PAGE_SIZE as u64));
    let reopened = PagedL2p::open_with_cache(
        page_store,
        cold_cache.clone(),
        tree.root(),
        tree.next_generation(),
    )
    .unwrap();
    let warmed = reopened.warmup_all_pages().unwrap();
    assert!(warmed >= 5, "root plus four leaves must be resident");
    let misses_after_warm = cold_cache.stats().misses;
    for lba in lbas {
        assert!(reopened.get(lba).unwrap().is_some());
    }
    assert_eq!(cold_cache.stats().misses, misses_after_warm);
}

#[test]
fn warmup_respects_pin_budget() {
    let (_d, mut t) = mk_tree_with_pin(1);
    // Level-2 tree with multiple level-1 index pages under the
    // root (> 256 slots = 2+ level-1 pages + root).
    for i in 0..400u64 {
        t.insert(i << GROUP_SHIFT, v((i & 0xff) as u8)).unwrap();
    }
    assert!(t.root_level() >= 2);
    t.flush().unwrap();
    t.checkpoint_committed(1000).unwrap();
    let stats = t.warmup_index_pages().unwrap();
    assert!(stats.skipped_budget);
    assert_eq!(t.buf.page_cache().pinned_pages(), 1);
}

#[test]
fn warmup_does_not_pin_leaves() {
    let (_d, mut t) = mk_tree_with_pin(64);
    t.insert(3, v(3)).unwrap();
    t.flush().unwrap();
    t.checkpoint_committed(1000).unwrap();
    let stats = t.warmup_index_pages().unwrap();
    assert_eq!(stats.pages_pinned, 1, "the root");
    assert_eq!(t.buf.page_cache().pinned_pages(), 1);
}

#[test]
fn warmup_is_idempotent() {
    let (_d, mut t) = mk_tree_with_pin(64);
    for i in 0..300u64 {
        t.insert(i << GROUP_SHIFT, v((i & 0xff) as u8)).unwrap();
    }
    t.flush().unwrap();
    t.checkpoint_committed(1000).unwrap();
    let a = t.warmup_index_pages().unwrap();
    let b = t.warmup_index_pages().unwrap();
    assert_eq!(a.pages_pinned, b.pages_pinned);
    assert_eq!(t.buf.page_cache().pinned_pages(), a.pages_pinned);
}

#[test]
fn writeback_promotes_unchanged_arcs_and_persists_to_disk() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps.clone()).unwrap();
    // Two distant LBAs guarantee at least one index plus two leaves.
    t.insert(1, v(11)).unwrap();
    t.insert(500_000, v(22)).unwrap();
    let dirty_before = t.dirty_page_count();
    assert!(
        dirty_before >= 2,
        "expected at least one leaf + index dirty, got {dirty_before}",
    );

    let snap = t.writeback_dirty_snapshot();
    let pages_attempted = snap.pages_count();
    assert_eq!(pages_attempted, dirty_before);
    let flushed = snap.write(1).unwrap();
    let mut sealed = Vec::new();
    flushed.append_sealed_pages(&mut sealed);
    ps.write_sealed_page_runs(sealed).unwrap();
    ps.sync().unwrap();

    let (promoted, kept) = t.install_writeback(&flushed);
    assert_eq!(kept, 0, "no concurrent mutation, nothing should stay dirty");
    assert_eq!(promoted, pages_attempted);
    assert_eq!(t.dirty_page_count(), 0);

    // Cross-check by reopening the page store with a fresh tree —
    // proves the bytes we wrote are durable, not just memory state.
    let root = t.root();
    let next_gen = 100;
    drop(t);
    let mut t2 = PagedL2p::open(ps, root, next_gen).unwrap();
    assert_eq!(t2.get(1).unwrap(), Some(v(11)));
    assert_eq!(t2.get(500_000).unwrap(), Some(v(22)));
}

#[test]
fn writeback_keeps_pages_dirty_when_arc_changed_mid_io() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps.clone()).unwrap();
    t.insert(1, v(11)).unwrap();
    t.insert(500_000, v(22)).unwrap();

    // Snapshot first, THEN mutate the same leaves to model the
    // background writeback IO window racing a writer.
    let snap = t.writeback_dirty_snapshot();
    assert!(snap.pages_count() >= 2);
    t.insert(1, v(99)).unwrap();
    t.insert(500_000, v(88)).unwrap();

    let flushed = snap.write(1).unwrap();
    let mut sealed = Vec::new();
    flushed.append_sealed_pages(&mut sealed);
    ps.write_sealed_page_runs(sealed).unwrap();
    ps.sync().unwrap();

    let (promoted, kept) = t.install_writeback(&flushed);
    assert!(
        kept >= 2,
        "Arc-mutated leaves must stay dirty, got promoted={promoted} kept={kept}",
    );
    assert!(t.dirty_page_count() >= 2);

    // In-memory state still reflects the post-snapshot writes.
    assert_eq!(t.get(1).unwrap(), Some(v(99)));
    assert_eq!(t.get(500_000).unwrap(), Some(v(88)));
}

#[test]
fn writeback_on_clean_tree_is_a_noop() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps.clone()).unwrap();
    t.insert(1, v(11)).unwrap();
    t.flush().unwrap();
    assert_eq!(t.dirty_page_count(), 0);

    let snap = t.writeback_dirty_snapshot();
    assert!(snap.is_empty());
    let flushed = snap.write(1).unwrap();
    assert_eq!(flushed.pages_count(), 0);
    let (promoted, kept) = t.install_writeback(&flushed);
    assert_eq!((promoted, kept), (0, 0));
}

// -------- leaves of different sizes ------------------------------------

/// An uncompressed block; those of one `stamp` with ascending PBAs share a run.
fn block(pba: u64, stamp: u64) -> L2pValue {
    let mut v = crate::testing::l2p_value(0);
    v.0[0..8].copy_from_slice(&pba.to_be_bytes());
    v.0[9..13].copy_from_slice(&4096u32.to_be_bytes());
    v.0[21..25].copy_from_slice(&(pba as u32 ^ stamp as u32).to_be_bytes());
    v.with_seq(stamp).with_birth_lsn(stamp)
}

/// The slots each leaf of the group at `base` fills.
fn leaves(t: &mut PagedL2p, base: u64) -> Vec<usize> {
    let slots = t.group_slots(base).unwrap();
    crate::places::pages_of(&slots, NULL_PAGE).map(|(place, _)| place.slots).collect()
}

fn set(t: &mut PagedL2p, lsn: Lsn, entries: impl IntoIterator<Item = (u64, L2pValue)>) {
    let entries: Vec<_> = entries.into_iter().map(|(lba, v)| (lba, Some(v))).collect();
    t.apply_group_deferred_finish(&entries, lsn).unwrap();
    t.finish_batch_apply().unwrap();
}

#[test]
fn a_leaf_is_as_large_as_its_mappings_allow() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    // One extent for the whole group, then single blocks here and there.
    set(&mut t, 1, (0..512).map(|i| (i, block(10_000 + i, 1))));
    assert_eq!(leaves(&mut t, 0), [4]);
    let mut lsn = 1;
    let mut overwrite = |t: &mut PagedL2p, lbas: std::ops::Range<u64>| {
        for lba in lbas.step_by(2) {
            lsn += 1;
            set(t, lsn, [(lba, block(50_000 + 7 * lsn, lsn))]);
        }
    };
    overwrite(&mut t, 0..160);
    assert_eq!(leaves(&mut t, 0), [2, 2], "the half that was not written stays in one");
    overwrite(&mut t, 0..256);
    assert_eq!(leaves(&mut t, 0), [1, 1, 2]);
    for lba in 0..512 {
        assert_eq!(t.get(lba).unwrap().is_some(), true);
    }
    t.flush().unwrap();
    t.check_invariants().unwrap();
    // Written in one go again: one leaf.
    set(&mut t, 1000, (0..512).map(|i| (i, block(90_000 + i, 1000))));
    assert_eq!(leaves(&mut t, 0), [4]);
    // Deletes shrink it, down to nothing.
    let all: Vec<_> = (0..511).map(|lba| (lba, None)).collect();
    t.apply_group_deferred_finish(&all, 1001).unwrap();
    assert_eq!(leaves(&mut t, 0), [4]);
    assert_eq!(t.delete(511).unwrap(), Some(block(90_511, 1000)));
    assert_eq!(leaves(&mut t, 0), []);
    t.flush().unwrap();
    t.check_invariants().unwrap();
}

#[test]
fn leaves_that_would_soon_be_split_again_are_not_joined() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    // 14 B and a stamp's 9 B each: 170 fill a page.
    let scattered = |lbas: std::ops::Range<u64>| lbas.map(|i| (i, block(1000 + 3 * i, 1 + i)));
    set(&mut t, 1, scattered(0..100).chain(scattered(128..210)));
    assert_eq!(leaves(&mut t, 0), [1, 1], "182 do not fit a page");
    let mut only = |t: &mut PagedL2p, n: u64| {
        let gone = (100 - n..100).chain(210 - n..210).map(|lba| (lba, None));
        t.apply_group_deferred_finish(&gone.collect::<Vec<_>>(), 2).unwrap();
        leaves(t, 0)
    };
    assert_eq!(only(&mut t, 10), [1, 1], "162 leave too little room");
    assert_eq!(only(&mut t, 30), [4]);
}

#[test]
fn an_operation_that_fails_changes_nothing() {
    let (_d, ps) = mk_store();
    let mut t = PagedL2p::create(ps).unwrap();
    t.insert(3, block(1, 1)).unwrap();
    let before = (t.root(), t.root_level());
    let mut too_large = block(5, 5);
    too_large.0[9..13].fill(0xFF);
    // The last one: PBAs that no leaf can hold together.
    for bad in [(4, too_large), (1 << 30, too_large), (4, block(1 << 41, 1))] {
        let entries = [(bad.0 + 1, Some(block(7, 7))), (bad.0, Some(bad.1))];
        assert!(t.apply_group_deferred_finish(&entries, 9).is_err());
    }
    assert!(t.apply_group_deferred_finish(&[(3, None), (512, None)], 9).is_err());
    t.finish_batch_apply().unwrap();
    assert_eq!((t.root(), t.root_level()), before);
    assert_eq!(t.get(3).unwrap(), Some(block(1, 1)));
    assert_eq!(t.get(4).unwrap(), None);
}

/// Extents, single blocks and deletes at random, in one shard of three, with
/// snapshots in between: the tree always holds what a map holds, and every
/// snapshot keeps what it was.
#[test]
fn random_group_operations_match_a_map() {
    use rand::{Rng, SeedableRng};
    use std::collections::BTreeMap;

    for seed in 0..12 {
        let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(seed);
        let (_d, ps) = mk_store();
        let cache = Arc::new(PageCache::new(ps.clone(), DEFAULT_PAGE_CACHE_BYTES));
        let keys = L2pKeys::new(seed as usize % 3, 3);
        let mut t = PagedL2p::create_with_cache(ps, cache.clone(), keys, 1).unwrap();
        let mut model = BTreeMap::new();
        let mut snapshots: Vec<(PageId, BTreeMap<u64, L2pValue>)> = Vec::new();
        let mut watermarks = Vec::new();
        let groups: Vec<u64> = (0..24)
            .map(|i| if i < 20 { i } else { i * 70_001 })
            .filter(|&g| keys.local(g << GROUP_SHIFT).is_some())
            .collect();
        let mut pba = 0;
        for lsn in 2..600 {
            let base = groups[rng.gen_range(0..groups.len())] << GROUP_SHIFT;
            let mut entries = Vec::new();
            for _ in 0..rng.gen_range(1..4) {
                let first = rng.gen_range(0..512);
                let len = [1, 1, 8, 200, 512][rng.gen_range(0..5)].min(512 - first);
                let delete = rng.gen_ratio(1, 4);
                pba += 1000;
                for lba in first..first + len {
                    entries.push((base + lba, (!delete).then(|| block(pba + lba, lsn))));
                }
            }
            let found = t.apply_group_deferred_finish(&entries, lsn).unwrap();
            t.finish_batch_apply().unwrap();
            for ((lba, value), found) in entries.into_iter().zip(found) {
                let was = match value {
                    Some(value) => model.insert(lba, value),
                    None => model.remove(&lba),
                };
                assert_eq!(found, was, "seed {seed} LSN {lsn} LBA {lba}");
            }
            if lsn % 60 == 0 {
                t.flush().unwrap();
                t.check_invariants().unwrap();
                snapshots.push((t.root(), model.clone()));
                watermarks.push(lsn);
                t.set_snapshot_wms(watermarks.clone());
                t.checkpoint_committed(lsn).unwrap();
            }
            if lsn % 20 == 0 {
                let view = t.snapshot_read_view();
                let all: Vec<_> = view.range(..).unwrap().map(|r| r.unwrap()).collect();
                assert!(all.iter().copied().eq(model.iter().map(|(&l, &v)| (l, v))));
                let (a, b) = (base + 100, base + 1300);
                let part: Vec<_> = view.range(a..b).unwrap().map(|r| r.unwrap()).collect();
                assert!(part.into_iter().eq(model.range(a..b).map(|(&l, &v)| (l, v))));
                let lbas: Vec<u64> = (0..300).map(|i| base + (i * 37) % 512).collect();
                let got = view.multi_get(&lbas).unwrap();
                assert!(lbas.iter().zip(&got).all(|(lba, v)| model.get(lba) == v.as_ref()));
            }
        }
        for (root, model) in &snapshots {
            let all: Vec<_> = t.range_at(*root, ..).unwrap().map(|r| r.unwrap()).collect();
            assert!(all.into_iter().eq(model.iter().map(|(&l, &v)| (l, v))), "seed {seed}");
        }
        // What changed since a snapshot, leaves of different sizes included.
        t.flush().unwrap();
        let view = |root| Arc::new(ReadView::of_durable_root(root, &cache).unwrap());
        let now = view(t.root());
        let (root, then) = &snapshots[snapshots.len() - 2];
        let pin = crate::paged::read_view::PinView {
            view: view(*root),
            from: 3000,
        };
        let mut changed = Vec::new();
        now.for_each_not_in(&(500..u64::MAX), &[pin], |lba, v| Ok(changed.push((lba, v)))).unwrap();
        let want = model.range(500..).filter(|&(lba, v)| *lba < 3000 || then.get(lba) != Some(v));
        assert!(changed.into_iter().eq(want.map(|(&l, &v)| (l, v))), "seed {seed}");
    }
}
