use super::*;
use rand::{Rng, SeedableRng};
use tempfile::TempDir;

fn store() -> (TempDir, PageStore) {
    let dir = TempDir::new().unwrap();
    let store = PageStore::create(dir.path().join("pages")).unwrap();
    (dir, store)
}

/// Write a checkpoint's pages, install it, and free what it superseded.
fn commit(store: &PageStore, map: &mut PageMap, ckpt: PageMapCheckpoint) {
    store.write_sealed_page_runs(ckpt.sealed.clone()).unwrap();
    store.sync().unwrap();
    let superseded = ckpt.superseded.clone();
    *map = ckpt.into_next();
    store.free_many(&superseded, 0).unwrap();
    store.try_reclaim().unwrap();
}

fn reopen(store: &PageStore, map: &PageMap) -> (PageMap, Vec<PageId>, Vec<u8>) {
    PageMap::open(store, map.root(), PageMapKind::Refcount).unwrap()
}

fn data_pids(store: &PageStore, n: usize) -> Vec<PageId> {
    store.allocate_batch(n).unwrap()
}

#[test]
fn empty_table_round_trips() {
    let (_d, store) = store();
    let mut map = PageMap::empty(PageMapKind::Refcount);
    let ckpt = map.checkpoint(&store, b"xy", &[], &[], 7).unwrap();
    assert_eq!(ckpt.sealed.len(), 1, "an empty table is just a root");
    commit(&store, &mut map, ckpt);
    let (reopened, table, extra) = reopen(&store, &map);
    assert!(table.is_empty());
    assert_eq!(extra, b"xy");
    assert_eq!(reopened.referenced_pids(), vec![map.root()]);
}

#[test]
fn small_table_lives_in_the_root() {
    let (_d, store) = store();
    let mut map = PageMap::empty(PageMapKind::Refcount);
    let table = data_pids(&store, ROOT_FANOUT);
    let ckpt = map.checkpoint(&store, &[], &table, &[], 1).unwrap();
    assert_eq!(ckpt.sealed.len(), 1);
    commit(&store, &mut map, ckpt);
    assert_eq!(reopen(&store, &map).1, table);
}

#[test]
fn unchanged_table_is_a_noop() {
    let (_d, store) = store();
    let mut map = PageMap::empty(PageMapKind::Refcount);
    let table = data_pids(&store, 3000);
    let ckpt = map.checkpoint(&store, &[], &table, &[], 1).unwrap();
    commit(&store, &mut map, ckpt);
    let root = map.root();
    let ckpt = map.checkpoint(&store, &[], &table, &[], 2).unwrap();
    assert!(ckpt.is_noop());
    assert!(ckpt.superseded.is_empty());
    assert_eq!(ckpt.root(), root);
}

#[test]
fn one_change_rewrites_one_path_into_fresh_pids() {
    let (_d, store) = store();
    let mut map = PageMap::empty(PageMapKind::Refcount);
    // Height 2: ROOT_FANOUT * NODE_FANOUT < len.
    let len = ROOT_FANOUT * NODE_FANOUT + 10;
    let mut table: Vec<PageId> = (0..len as u64).map(|i| 1_000_000 + i).collect();
    let ckpt = map.checkpoint(&store, &[], &table, &[], 1).unwrap();
    commit(&store, &mut map, ckpt);
    let before: std::collections::HashSet<PageId> = map.referenced_pids().into_iter().collect();

    table[12345] = 42;
    let ckpt = map.checkpoint(&store, &[], &table, &[12345], 2).unwrap();
    // level-0 node + level-1 node + root.
    assert_eq!(ckpt.sealed.len(), 3);
    assert_eq!(ckpt.superseded.len(), 3);
    for (pid, _) in &ckpt.sealed {
        assert!(!before.contains(pid), "checkpoint must never reuse a live pid");
    }
    for pid in &ckpt.superseded {
        assert!(before.contains(pid));
    }
    commit(&store, &mut map, ckpt);
    assert_eq!(reopen(&store, &map).1, table);
}

#[test]
fn all_zero_ranges_take_no_node_pages() {
    let (_d, store) = store();
    let mut map = PageMap::empty(PageMapKind::Refcount);
    let len = NODE_FANOUT * 40;
    let mut table = vec![0; len];
    table[3] = 77;
    table[len - 1] = 88;
    let ckpt = map.checkpoint(&store, &[], &table, &[], 1).unwrap();
    // Two non-empty level-0 nodes + root.
    assert_eq!(ckpt.sealed.len(), 3);
    commit(&store, &mut map, ckpt);
    assert_eq!(reopen(&store, &map).1, table);

    // Emptying a node drops its page.
    table[3] = 0;
    let ckpt = map.checkpoint(&store, &[], &table, &[3], 2).unwrap();
    assert_eq!(ckpt.sealed.len(), 1, "only the root is rewritten");
    assert_eq!(ckpt.superseded.len(), 2, "old root + the emptied node");
    commit(&store, &mut map, ckpt);
    assert_eq!(reopen(&store, &map).1, table);
}

#[test]
fn growth_changes_height_and_rebuilds() {
    let (_d, store) = store();
    let mut map = PageMap::empty(PageMapKind::Refcount);
    let mut table: Vec<PageId> = (0..10u64).map(|i| 500 + i).collect();
    let ckpt = map.checkpoint(&store, &[], &table, &[], 1).unwrap();
    commit(&store, &mut map, ckpt);
    // Grow past the root's fan-out, then past one level.
    for target in [ROOT_FANOUT + 1, ROOT_FANOUT * NODE_FANOUT + 1] {
        while table.len() < target {
            table.push(10_000 + table.len() as u64);
        }
        let ckpt = map.checkpoint(&store, &[], &table, &[], 2).unwrap();
        commit(&store, &mut map, ckpt);
        assert_eq!(reopen(&store, &map).1, table);
    }
    // Growth within a height only touches the tail.
    table.push(99);
    let ckpt = map.checkpoint(&store, &[], &table, &[], 3).unwrap();
    assert!(ckpt.sealed.len() <= 3);
    commit(&store, &mut map, ckpt);
    assert_eq!(reopen(&store, &map).1, table);
}

#[test]
fn wrong_kind_is_rejected() {
    let (_d, store) = store();
    let mut map = PageMap::empty(PageMapKind::Refcount);
    let ckpt = map.checkpoint(&store, &[], &[5, 6], &[], 1).unwrap();
    commit(&store, &mut map, ckpt);
    assert!(PageMap::open(&store, map.root(), PageMapKind::Cuckoo).is_err());
}

#[test]
fn abandoned_checkpoint_keeps_the_published_map_readable() {
    let (_d, store) = store();
    let mut map = PageMap::empty(PageMapKind::Refcount);
    let mut table: Vec<PageId> = (0..5000u64).map(|i| 7_000 + i).collect();
    let ckpt = map.checkpoint(&store, &[], &table, &[], 1).unwrap();
    commit(&store, &mut map, ckpt);
    let published = table.clone();
    table[10] = 1;
    table[4999] = 2;
    let ckpt = map.checkpoint(&store, &[], &table, &[10, 4999], 2).unwrap();
    // "Crash" after writing the fresh pages but before publishing the root.
    store.write_sealed_page_runs(ckpt.sealed.clone()).unwrap();
    assert_eq!(reopen(&store, &map).1, published);
}

#[test]
fn random_updates_match_a_model() {
    let (_d, store) = store();
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(0x5eed);
    let mut map = PageMap::empty(PageMapKind::Cuckoo);
    let mut table: Vec<PageId> = vec![0; 2000];
    for round in 0..60u64 {
        let mut dirty = Vec::new();
        let changes = rng.gen_range(0..200);
        for _ in 0..changes {
            let i = rng.gen_range(0..table.len());
            table[i] = if rng.gen_bool(0.2) {
                0
            } else {
                rng.gen_range(1..1_000_000)
            };
            dirty.push(i);
        }
        if rng.gen_bool(0.1) {
            let grow = rng.gen_range(1..NODE_FANOUT * 3);
            let old = table.len();
            table.resize(old + grow, 0);
            table[old + grow - 1] = round + 1;
        }
        let ckpt = map.checkpoint(&store, b"seed", &table, &dirty, round).unwrap();
        commit(&store, &mut map, ckpt);
        let (reopened, got, extra) =
            PageMap::open(&store, map.root(), PageMapKind::Cuckoo).unwrap();
        assert_eq!(got, table, "round {round}");
        assert_eq!(extra, b"seed");
        let mut a = reopened.referenced_pids();
        let mut b = map.referenced_pids();
        a.sort_unstable();
        b.sort_unstable();
        assert_eq!(a, b);
    }
}
