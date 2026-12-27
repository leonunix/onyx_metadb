use super::*;
use crate::metrics::MetaMetrics;
use std::collections::BTreeMap;
use tempfile::TempDir;

/// Blocks this far apart never share a page.
const GROUP: u64 = GROUP_PBAS as u64;

struct Fixture {
    _dir: TempDir,
    cache: Arc<PageCache>,
    metrics: Arc<MetaMetrics>,
    a: PagedRefcountArray,
}

fn fixture() -> Fixture {
    let dir = TempDir::new().unwrap();
    let page_store = Arc::new(PageStore::create(&dir.path().join("pages")).unwrap());
    let metrics = Arc::new(MetaMetrics::new());
    page_store.attach_metrics(metrics.clone());
    let cache = Arc::new(PageCache::new(page_store.clone(), 64 * 1024 * 1024));
    let a = PagedRefcountArray::create(page_store, cache.clone(), RcKeys::WHOLE).unwrap();
    Fixture { _dir: dir, cache, metrics, a }
}

impl Fixture {
    fn reopen(&self, root: PageId) -> Result<PagedRefcountArray> {
        PagedRefcountArray::open(
            self.a.page_store.clone(),
            self.a.page_cache.clone(),
            RcKeys::WHOLE,
            root,
        )
    }

    fn evict_all(&self) {
        for pid in self.pids() {
            self.cache.invalidate(pid);
        }
    }

    fn pids(&self) -> Vec<PageId> {
        pages_of(&self.a.inner.lock().table, HOLE).map(|(_, pid)| pid).collect()
    }

    fn reachable(&self, root: PageId) -> HashSet<PageId> {
        let mut pids = HashSet::new();
        walk_pages(&self.a.page_store, RcKeys::WHOLE, root, |pid| {
            assert!(pids.insert(pid), "page {pid} is in the table twice");
        })
        .unwrap();
        pids
    }
}

fn pending(delta: i64, lsn: Lsn) -> Pending {
    Pending {
        delta,
        last_lsn: lsn,
    }
}

fn fold(a: &PagedRefcountArray, deltas: &[(Pba, i64, Lsn)]) -> StagedDeltas {
    a.stage_deltas(&mut to_pending(deltas), false).unwrap()
}

fn fold_and_write(a: &PagedRefcountArray, deltas: &[(Pba, i64, Lsn)]) {
    a.apply_deltas(to_pending(deltas)).unwrap();
}

fn to_pending(deltas: &[(Pba, i64, Lsn)]) -> Vec<(Pba, Pending)> {
    deltas.iter().map(|&(pba, delta, lsn)| (pba, pending(delta, lsn))).collect()
}

#[test]
fn an_empty_array_counts_nothing() {
    let Fixture { a, .. } = &fixture();
    assert_eq!(a.get(0).unwrap(), 0);
    assert_eq!(a.get(99_999_999).unwrap(), 0);
    assert_eq!(a.page_lsn(7).unwrap(), 0);
    assert_eq!(a.allocated_data_pages(), 0);
    assert_eq!(a.pba_end(), 0);
}

#[test]
fn blocks_close_to_each_other_share_a_page_and_its_lsn() {
    let Fixture { a, .. } = &fixture();
    let near = GROUP - 1;
    fold_and_write(a, &[(1, 1, 100), (2, 2, 101), (near, 5, 102), (GROUP, 1, 50)]);
    assert_eq!([1, 2, 3, near, GROUP].map(|pba| a.get(pba).unwrap()), [1, 2, 0, 5, 1]);
    assert_eq!([1, 3, near, GROUP].map(|pba| a.page_lsn(pba).unwrap()), [102, 102, 102, 50]);
    assert_eq!(a.allocated_data_pages(), 2);
    assert_eq!(a.pba_end(), GROUP * 2);
}

#[test]
fn a_hole_between_pages_costs_no_page() {
    let Fixture { a, .. } = &fixture();
    fold_and_write(a, &[(5, 1, 100), (GROUP + 7, 1, 101), (GROUP * 3 + 1, 1, 102)]);
    assert_eq!(a.allocated_data_pages(), 3);
    assert_eq!(a.get(GROUP * 2).unwrap(), 0);
}

#[test]
fn a_fold_reads_its_pages_in_bounded_batches() {
    for (pages, calls) in [(8, 1), (FOLD_BATCH_GROUPS + 1, 2)] {
        let f = fixture();
        let deltas = |lsn| -> Vec<_> {
            (0..pages as u64).map(|page| (page * GROUP + 7, 1, lsn)).collect()
        };
        fold_and_write(&f.a, &deltas(100));
        f.evict_all();

        let before = f.metrics.snapshot();
        let staged = fold(&f.a, &deltas(200));
        let after = f.metrics.snapshot();
        assert_eq!(after.meta_io_read_calls - before.meta_io_read_calls, calls);
        assert_eq!(after.meta_io_read_ops - before.meta_io_read_ops, pages as u64);
        assert_eq!(staged.max_lsn, 200);
        f.a.write_staged_pages(&staged).unwrap();
        for (pba, ..) in [deltas(0)[0], deltas(0)[pages - 1]] {
            assert_eq!(f.a.get_with_page_lsn(pba).unwrap(), (2, 200));
        }
    }
}

#[test]
fn a_fold_keeps_the_deltas_and_the_order_of_those_for_one_block() {
    let Fixture { a, .. } = &fixture();
    let (p0, p1) = (7, GROUP + 9);
    fold_and_write(a, &[(p0, 1, 100), (p1, 2, 100)]);

    // A condense has several deltas for a block, and an abort wants them back.
    let mut deltas = to_pending(&[(p1, 1, 201), (p0, 1, 200), (p0, -1, 202)]);
    let staged = a.stage_deltas(&mut deltas, false).unwrap();
    assert_eq!(deltas, to_pending(&[(p0, 1, 200), (p0, -1, 202), (p1, 1, 201)]));
    a.write_staged_pages(&staged).unwrap();
    assert_eq!([p0, p1].map(|pba| a.get(pba).unwrap()), [1, 3]);
}

#[test]
fn a_delta_that_the_page_has_already_is_skipped_unless_forced() {
    let Fixture { a, .. } = &fixture();
    fold_and_write(a, &[(7, 1, 100)]);
    let staged = fold(a, &[(7, 1, 100), (8, 1, 99)]);
    assert!(staged.is_empty(), "nothing has changed, so there is nothing to write");
    assert_eq!([7, 8].map(|pba| a.get(pba).unwrap()), [1, 0]);

    a.stage_deltas(&mut to_pending(&[(7, 1, 100)]), true).unwrap();
    assert_eq!(a.get(7).unwrap(), 2);
}

#[test]
fn a_page_without_a_count_above_zero_is_kept_for_its_lsn() {
    let Fixture { a, .. } = &fixture();
    fold_and_write(a, &[(7, 1, 100)]);
    fold_and_write(a, &[(7, -1, 200)]);
    assert_eq!(a.get_with_page_lsn(7).unwrap(), (0, 200));
    assert_eq!(a.allocated_data_pages(), 1);
}

#[test]
fn many_gets_answer_in_the_order_asked() {
    let f = &fixture();
    let (p0, p0_last, p1, hole, p3) =
        (5, GROUP - 1, GROUP + 7, GROUP * 2 + 9, GROUP * 3 + 11);
    // The page of the highest blocks first, and one page not written yet.
    fold_and_write(&f.a, &[(p3, 5, 300)]);
    fold_and_write(&f.a, &[(p0, 2, 100), (p0_last, 4, 101)]);
    f.evict_all();
    let staged = fold(&f.a, &[(p1, 3, 200), (p1 + 1, 6, 201)]);
    f.cache.invalidate(staged.at.new[0].pid);

    let sorted = [
        (p0, (2, 101)),
        (p0_last, (4, 101)),
        (p1, (3, 201)),
        (p1 + 1, (6, 201)),
        (hole, (0, 0)),
        (p3, (5, 300)),
        (GROUP * 50, (0, 0)),
    ];
    for asked in [&[0, 1, 2, 3, 4, 5, 6][..], &[2, 6, 0, 2, 5, 4, 1, 3]] {
        let pbas: Vec<Pba> = asked.iter().map(|&i| sorted[i].0).collect();
        let want: Vec<_> = asked.iter().map(|&i| sorted[i].1).collect();
        assert_eq!(f.a.get_many_with_page_lsn(&pbas).unwrap(), want);
    }
}

#[test]
fn a_shard_only_answers_for_its_own_blocks() {
    let dir = TempDir::new().unwrap();
    let page_store = Arc::new(PageStore::create(&dir.path().join("pages")).unwrap());
    let cache = Arc::new(PageCache::new(page_store.clone(), 64 * 1024 * 1024));
    let keys = RcKeys::new(2, 4);
    let a = PagedRefcountArray::create(page_store.clone(), cache.clone(), keys).unwrap();
    let mut own: Vec<Pba> = Vec::new();
    for group in 0..64 {
        let pba = group * GROUP + 3;
        if RcKeys::route(pba, 4) == 2 {
            fold_and_write(&a, &[(pba, 1, 10)]);
            own.push(pba);
        } else {
            assert!(a.get(pba).is_err());
            assert!(a.get_many_with_page_lsn(&[pba]).is_err());
            assert!(a.apply_deltas(vec![(pba, pending(1, 10))]).is_err());
        }
    }
    assert_eq!(a.iter_live().unwrap(), own.iter().map(|&pba| (pba, 1)).collect::<Vec<_>>());
    assert_eq!(a.pba_end(), (own.last().unwrap() / GROUP + 1) * GROUP);

    a.flush_meta().unwrap();
    let root = a.meta_page_id();
    let open = |keys| PagedRefcountArray::open(page_store.clone(), cache.clone(), keys, root);
    assert_eq!(open(keys).unwrap().get(own[0]).unwrap(), 1);
    assert!(open(RcKeys::new(3, 4)).is_err());
    assert!(open(RcKeys::new(2, 8)).is_err());
}

#[test]
fn the_table_outgrows_the_map_root() {
    let f = &fixture();
    let far = ((crate::page_map::ROOT_FANOUT + 1) * SLOT_PBAS) as Pba;
    fold_and_write(&f.a, &[(7, 1, 1), (far, 1, 1)]);
    f.a.flush_meta().unwrap();
    assert_eq!(f.reopen(f.a.meta_page_id()).unwrap().get(far).unwrap(), 1);
    let listed = PagedRefcountArray::referenced_page_ids(&f.a.page_store, f.a.meta_page_id());
    let listed: HashSet<PageId> = listed.unwrap().into_iter().collect();
    assert_eq!(listed, f.reachable(f.a.meta_page_id()));
    assert!(f.pids().iter().all(|pid| listed.contains(pid)));
}

#[test]
fn a_fold_leaves_the_published_pages_alone() {
    let f = &fixture();
    let a = &f.a;
    fold_and_write(a, &[(7, 1, 1), (GROUP, 2, 2)]);
    a.flush_meta().unwrap();
    let root = a.meta_page_id();
    a.published(root);
    let published = f.reachable(root);

    let staged = fold(a, &[(7, 1, 3), (GROUP, -1, 4)]);
    assert!(staged.at.new.iter().all(|at| !published.contains(&at.pid)));
    assert!(staged.at.old.iter().all(|at| published.contains(&at.pid)));
    a.write_staged_pages(&staged).unwrap();
    let map = a.build_map().unwrap().expect("table changed");
    assert!(map.sealed().iter().all(|(pid, _)| !published.contains(pid)));
    let old = f.reopen(root).unwrap();
    assert_eq!([7, GROUP].map(|pba| old.get(pba).unwrap()), [1, 2]);

    a.page_store.write_sealed_page_runs(map.sealed().to_vec()).unwrap();
    a.install_map(map);
    let new_root = a.meta_page_id();
    let kept = f.reachable(new_root);
    let released: HashSet<PageId> = a.published(new_root).into_iter().collect();
    assert_eq!(released, published.difference(&kept).copied().collect());
    let new = f.reopen(new_root).unwrap();
    assert_eq!([7, GROUP].map(|pba| new.get(pba).unwrap()), [2, 1]);
}

#[test]
fn a_fold_can_be_taken_back() {
    let f = &fixture();
    let a = &f.a;
    fold_and_write(a, &[(7, 1, 1)]);
    a.flush_meta().unwrap();
    a.published(a.meta_page_id());
    let before = a.inner.lock().table.clone();
    let staged = fold(a, &[(7, 4, 3), (GROUP, 1, 3)]);
    assert_eq!([7, GROUP].map(|pba| a.get(pba).unwrap()), [5, 1]);
    a.revert(&staged.at);
    assert_eq!(a.inner.lock().table[..before.len()], before);
    assert_eq!([7, GROUP].map(|pba| a.get_with_page_lsn(pba).unwrap()), [(1, 1), (0, 0)]);
    assert_eq!(a.allocated_data_pages(), 1);
    assert_eq!(a.staged_overlay_len(), 0);
    assert!(a.pending_superseded(a.meta_page_id()).is_empty());
}

#[test]
fn a_page_that_is_not_written_yet_can_leave_the_cache() {
    let f = &fixture();
    fold_and_write(&f.a, &[(7, 1, 100)]);
    let staged = fold(&f.a, &[(7, 1, 200), (GROUP, 1, 200)]);
    for at in &staged.at.new {
        f.cache.invalidate(at.pid);
    }
    assert_eq!([7, GROUP].map(|pba| f.a.get_with_page_lsn(pba).unwrap()), [(2, 200), (1, 200)]);
    assert_eq!(f.a.iter_live().unwrap(), [(7, 2), (GROUP, 1)]);

    // The next fold has to start from it, too.
    let next = fold(&f.a, &[(8, 1, 300)]);
    f.cache.invalidate(next.at.new[0].pid);
    assert_eq!([7, 8].map(|pba| f.a.get(pba).unwrap()), [2, 1]);

    // Clearing the first fold leaves the page of the second one.
    f.a.write_staged_pages(&staged).unwrap();
    assert_eq!(f.a.staged_overlay_len(), 1);
    f.a.write_staged_pages(&next).unwrap();
    assert_eq!(f.a.staged_overlay_len(), 0);
    f.evict_all();
    assert_eq!([7, 8, GROUP].map(|pba| f.a.get(pba).unwrap()), [2, 1, 1]);
}

#[test]
fn warming_up_brings_every_page_into_the_cache() {
    let f = &fixture();
    fold_and_write(&f.a, &[(7, 1, 100), (GROUP * 2, 2, 101)]);
    f.evict_all();
    assert_eq!(f.a.warmup_data_pages().unwrap(), 2);
    let misses = f.cache.stats().misses;
    assert_eq!([7, GROUP * 2].map(|pba| f.a.get(pba).unwrap()), [1, 2]);
    assert_eq!(f.cache.stats().misses, misses);
}

/// Pages must split where counts are high and join where they are not any more,
/// and whatever happens in between, no page may be lost or freed twice.
#[test]
fn random_folds_agree_with_a_model() {
    std::thread::scope(|scope| {
        for seed in 0..8 {
            scope.spawn(move || random_folds(seed));
        }
    });
}

fn random_folds(seed: u64) {
    use rand::{Rng, SeedableRng};
    const GROUPS: u64 = 3;

    let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
    let f = fixture();
    let a = &f.a;
    a.published(a.meta_page_id());
    let mut model: BTreeMap<Pba, u32> = BTreeMap::new();
    let (mut split, mut joined) = (0, 0);
    let mut lsn = 0;
    for step in 0..60 {
        // Up for a while, then down.
        let up = step % 30 < 18;
        let mut next = model.clone();
        let mut deltas = Vec::new();
        for _ in 0..rng.gen_range(1..40) {
            let from = rng.gen_range(0..GROUPS * GROUP);
            let len = match rng.gen_range(0..5) {
                0 if up => rng.gen_range(1..9000),
                0 => rng.gen_range(1..GROUP * 2),
                _ => rng.gen_range(1..80),
            };
            lsn += 1;
            let most = [1, 3, 200, 70_000][rng.gen_range(0..4)];
            for pba in from..(from + len).min(GROUPS * GROUP) {
                let count = next.entry(pba).or_insert(0);
                let delta = if up { rng.gen_range(0..=most) } else { -i64::from(*count) };
                *count = (i64::from(*count) + delta) as u32;
                if delta != 0 {
                    deltas.push((pba, pending(delta, lsn)));
                }
            }
        }
        next.retain(|_, count| *count > 0);

        let staged = a.stage_deltas(&mut deltas, false).unwrap();
        assert_eq!(a.iter_live().unwrap(), Vec::from_iter(next.clone()), "{seed}/{step}");
        if rng.gen_bool(0.2) {
            // As if the write had failed.
            a.revert(&staged.at);
            assert_eq!(a.iter_live().unwrap(), Vec::from_iter(model.clone()), "{seed}/{step}");
            continue;
        }
        model = next;
        a.write_staged_pages(&staged).unwrap();
        split += usize::from(staged.at.new.len() > staged.at.old.len() + GROUPS as usize);
        joined += usize::from(staged.at.new.len() < staged.at.old.len());
        if rng.gen_bool(0.5) {
            let before = f.reachable(a.meta_page_id());
            a.flush_meta().unwrap();
            let root = a.meta_page_id();
            let after = f.reachable(root);
            let released = a.published(root);
            assert!(released.iter().all(|pid| !after.contains(pid)));
            assert!(before.difference(&after).all(|pid| released.contains(pid)));
            a.free_released(&released, lsn);
            assert_eq!(after.len(), a.allocated_data_pages() + map_pages(a));
            assert_eq!(f.reopen(root).unwrap().iter_live().unwrap(), Vec::from_iter(model.clone()));
        }
        let pbas: Vec<Pba> = (0..200).map(|_| rng.gen_range(0..GROUPS * GROUP)).collect();
        for (pba, (count, _)) in pbas.iter().zip(a.get_many_with_page_lsn(&pbas).unwrap()) {
            assert_eq!(count, model.get(pba).copied().unwrap_or(0), "{seed}/{step}: {pba}");
        }
    }
    assert!(split > 0 && joined > 0, "{seed}: {split} splits, {joined} joins");
}

fn map_pages(a: &PagedRefcountArray) -> usize {
    a.inner.lock().map.referenced_pids().len()
}
