//! `drop_snapshot` and `drop_volume`: which pages they free, what they read,
//! and what a crash or a failed sync cycle in the middle leaves behind.
//!
//! Debug builds compare the plan of every drop with a full walk over all trees
//! (`check_exclusive_pages`), so each drop in here is also checked for that.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use parking_lot::Mutex;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

use super::lifecycle_commit::{Fixture, fill_journal, finishes, lv, remap};
use super::refcount_audit::unallocatable_pages;
use super::snapshot_refcounts::assert_counts_below;
use super::*;
use crate::io_submitter::IoPriority;
use crate::page::{Page, PageType};
use crate::page_store::{IoLaneClass, MemDevice, PageDevice};
use crate::testing::faults::FaultAction;

const LEAF: Lba = crate::paged::format::LEAF_ENTRY_COUNT as Lba;
/// Above every block mapped in here.
const BLOCKS: Pba = 100_000;

type Mappings = BTreeMap<Lba, Pba>;

/// Map `count` LBAs, each in a leaf of its own, to `pba`, `pba + 1`, ...
fn map_leaves(db: &Db, vol: VolumeOrdinal, count: u64, pba: Pba) -> Mappings {
    let mapped: Mappings = (0..count).map(|i| (i * LEAF, pba + i)).collect();
    let entries: Vec<_> = mapped.iter().collect();
    for part in entries.chunks(512) {
        let mut tx = db.begin();
        for &(&lba, &pba) in part {
            tx.l2p_remap(vol, lba, lv(pba), None);
        }
        tx.commit_with_outcomes().unwrap();
    }
    mapped
}

fn assert_volume(db: &Db, vol: VolumeOrdinal, expected: &Mappings) {
    let found: Mappings = db
        .range_current(vol, ..)
        .unwrap()
        .map(|item| item.unwrap())
        .map(|(lba, value)| (lba, value.head_pba()))
        .collect();
    assert_eq!(&found, expected, "volume {vol}");
}

fn assert_snapshot(db: &Db, snap: SnapshotId, expected: &Mappings) {
    let view = db.snapshot_view(snap).unwrap();
    for (&lba, &pba) in expected {
        let found = view.get(lba).unwrap().map(|value| value.head_pba());
        assert_eq!(found, Some(pba), "snapshot {snap} lba {lba}");
    }
}

/// Reopen (a crash) and check that no page is lost for good.
fn assert_no_leak(f: &Fixture, db: Arc<Db>) -> Arc<Db> {
    db.flush().unwrap();
    drop(db);
    let db = f.reopen();
    let lost = unallocatable_pages(&db);
    assert!(lost.is_empty(), "leaked {lost:?}");
    let report = db.verify(Default::default()).unwrap();
    assert!(report.is_clean(), "{:?}", report.issues);
    db
}

/// The page list of a drop does not have to fit into the journal, and a full
/// journal does not matter either.
#[test]
fn a_drop_can_free_more_pages_than_a_journal_record_holds() {
    for threads in [false, true] {
        let (f, db) = Fixture::new(threads, 4);
        let vol = db.create_volume().unwrap();
        map_leaves(&db, vol, 1_500, 10_000);
        let snap = db.take_snapshot(vol).unwrap();
        let current = map_leaves(&db, vol, 1_500, 20_000);
        fill_journal(&db, vol);
        let report = db.drop_snapshot(snap).unwrap().unwrap();
        assert!(report.pages_freed > 1_500, "{}", report.pages_freed);
        assert_volume(&db, vol, &current);
        fill_journal(&db, vol);
        let report = db.drop_volume(vol).unwrap().unwrap();
        assert!(report.pages_freed > 1_500, "{}", report.pages_freed);
        assert_no_leak(&f, db);
    }
}

/// Everything a drop can be interrupted at: `Some(gone)` says whether it must
/// have happened after the restart, `None` that either is fine.
const INTERRUPTIONS: [(FaultPoint, Option<bool>); 7] = [
    (FaultPoint::DropBeforePublish, Some(false)),
    (FaultPoint::DeadListPostSegWriteBeforeManifest, Some(false)),
    (FaultPoint::BfgSyncMidway, Some(false)),
    (FaultPoint::ManifestFsyncBefore, None),
    (FaultPoint::ManifestFsyncAfter, None),
    (FaultPoint::DropPublishedBeforeFree, Some(true)),
    (FaultPoint::DropMidFree, Some(true)),
];

/// Fail `drop` at `point`; one inside a sync cycle at the one that publishes.
fn interrupt<T: Send + 'static>(
    faults: &FaultController,
    point: FaultPoint,
    drop: impl FnOnce() -> Result<T> + Send + 'static,
) {
    let planned = FaultPoint::DropBeforePublish;
    if point == planned {
        faults.install(planned, 1, FaultAction::Error);
        assert!(drop().is_err());
        return;
    }
    faults.install(planned, 1, FaultAction::Block);
    let dropper = std::thread::spawn(drop);
    while faults.hits(planned) == 0 {
        assert!(!dropper.is_finished(), "the drop never got to its publish");
        std::thread::sleep(Duration::from_millis(1));
    }
    faults.install(point, faults.hits(point) + 1, FaultAction::Error);
    faults.release_block(planned);
    assert!(dropper.join().unwrap().is_err(), "{point:?}");
    assert!(faults.fired(point), "{point:?}");
}

/// With authoritative refcounts the snapshot gives up its mappings before the
/// drop is planned: it is still there after an interruption, but only to be
/// dropped again.
#[test]
fn an_interrupted_snapshot_drop_loses_nothing() {
    for (threads, authoritative) in [(false, false), (false, true), (true, false), (true, true)] {
        for (point, gone) in INTERRUPTIONS {
            // Dropping the middle one merges dead lists; the youngest one's
            // heir is the head.
            for victim in [1, 2] {
                let (f, db) = Fixture::with_refcounts(threads, 64, authoritative);
                let vol = db.create_volume().unwrap();
                let mut snaps = Vec::new();
                for round in 0..3 {
                    let mapped = map_leaves(&db, vol, 60 - 10 * round, 1_000 * (round + 1));
                    let mut all: Mappings = snaps.last().map(|(_, m): &(_, Mappings)| m.clone()).unwrap_or_default();
                    all.extend(mapped);
                    snaps.push((db.take_snapshot(vol).unwrap(), all));
                }
                let mut current = snaps[2].1.clone();
                current.extend(map_leaves(&db, vol, 5, 9_000));
                let dropped = snaps[victim].0;
                interrupt(&f.faults, point, {
                    let db = db.clone();
                    move || db.drop_snapshot(dropped)
                });
                drop(db);

                let db = f.reopen();
                let survived = db.snapshots().iter().any(|s| s.id == dropped);
                assert_ne!(Some(survived), gone, "{point:?}");
                let lost = unallocatable_pages(&db);
                assert!(lost.is_empty(), "{point:?} leaked {lost:?}");
                let check = |db: &Db| {
                    assert_volume(db, vol, &current);
                    for (snap, mapped) in &snaps {
                        if db.snapshots().iter().any(|s| s.id == *snap) {
                            if authoritative && *snap == dropped {
                                assert!(db.snapshot_view(dropped).is_none());
                            } else {
                                assert_snapshot(db, *snap, mapped);
                            }
                        }
                    }
                    if authoritative {
                        assert_counts_below(db, BLOCKS, &format!("{point:?}"));
                    }
                };
                check(&db);
                assert_eq!(db.drop_snapshot(dropped).unwrap().is_some(), survived);
                check(&db);
                for (snap, _) in &snaps {
                    db.drop_snapshot(*snap).unwrap();
                    check(&db);
                }
                assert_no_leak(&f, db);
            }
        }
    }
}

#[test]
fn an_interrupted_volume_drop_loses_nothing() {
    for (threads, authoritative) in [(false, false), (false, true), (true, false), (true, true)] {
        for (point, gone) in INTERRUPTIONS {
            for clone in [false, true] {
                let (f, db) = Fixture::with_refcounts(threads, 64, authoritative);
                let source = db.create_volume().unwrap();
                let mut kept = map_leaves(&db, source, 50, 1_000);
                let (vol, mut mapped) = if clone {
                    let snap = db.take_snapshot(source).unwrap();
                    let clone = db.clone_volume(snap).unwrap();
                    // Authoritative refcounts keep the source for the clone.
                    assert_eq!(db.drop_snapshot(snap).is_err(), authoritative);
                    (clone, kept.clone())
                } else {
                    (db.create_volume().unwrap(), Mappings::new())
                };
                mapped.extend(map_leaves(&db, vol, 40, 2_000));
                db.flush().unwrap();
                mapped.extend(map_leaves(&db, vol, 20, 3_000));
                kept.extend(map_leaves(&db, source, 10, 4_000));
                interrupt(&f.faults, point, {
                    let db = db.clone();
                    move || db.drop_volume(vol)
                });
                drop(db);

                let db = f.reopen();
                let survived = db.volumes().contains(&vol);
                assert_ne!(Some(survived), gone, "{point:?}");
                let lost = unallocatable_pages(&db);
                assert!(lost.is_empty(), "{point:?} leaked {lost:?}");
                if survived {
                    assert_volume(&db, vol, &mapped);
                    assert!(db.drop_volume(vol).unwrap().is_some());
                }
                for snap in db.snapshots() {
                    db.drop_snapshot(snap.id).unwrap().unwrap();
                }
                assert_volume(&db, source, &kept);
                let db = assert_no_leak(&f, db);
                assert_volume(&db, source, &kept);
            }
        }
    }
}

/// A drop that fails before its publish gives back what it wrote, and the
/// engine can go on and drop the same thing.
#[test]
fn a_drop_can_be_repeated_after_it_failed() {
    let (f, db) = Fixture::new(false, 64);
    let vol = db.create_volume().unwrap();
    let mut snaps = Vec::new();
    for round in 1..=3 {
        map_leaves(&db, vol, 60, 1_000 * round);
        snaps.push(db.take_snapshot(vol).unwrap());
    }
    let current = map_leaves(&db, vol, 60, 9_000);
    let mut in_use = Vec::new();
    for _ in 0..3 {
        f.faults
            .install(FaultPoint::DropBeforePublish, 1, FaultAction::Error);
        assert!(db.drop_snapshot(snaps[1]).is_err());
        assert!(db.drop_volume(vol).is_err());
        f.faults.clear();
        db.flush().unwrap();
        db.drain_deferred_reclaim_durable().unwrap();
        in_use.push(db.verify(Default::default()).unwrap().live_pages);
        assert!(unallocatable_pages(&db).is_empty());
    }
    assert!(in_use.windows(2).all(|w| w[0] == w[1]), "{in_use:?}");
    for snap in snaps {
        db.drop_snapshot(snap).unwrap().unwrap();
        assert_volume(&db, vol, &current);
    }
    assert_no_leak(&f, db);
}

/// A commit that failed while it was applied leaves the trees half-changed:
/// nothing may be snapshotted or dropped on top of that.
#[test]
fn nothing_is_snapshotted_or_dropped_after_a_commit_failed_midway() {
    for threads in [false, true] {
        let (f, db) = Fixture::new(threads, 64);
        let vol = db.create_volume().unwrap();
        let mapped = map_leaves(&db, vol, 20, 1_000);
        let snap = db.take_snapshot(vol).unwrap();
        let other = db.create_volume().unwrap();
        db.flush().unwrap();
        f.faults
            .install(FaultPoint::CommitPostApplyBeforeLsnBump, 1, FaultAction::Error);
        let mut tx = db.begin();
        tx.l2p_remap(vol, 0, lv(9_000), None);
        assert!(tx.commit_with_outcomes().is_err());
        f.faults.clear();
        let errors = [
            db.take_snapshot(vol).unwrap_err(),
            db.drop_snapshot(snap).unwrap_err(),
            db.drop_volume(other).unwrap_err(),
        ];
        for err in errors {
            assert!(err.to_string().contains("commit pipeline failed"), "{err}");
        }
        drop(db);

        let db = f.reopen();
        assert_snapshot(&db, snap, &mapped);
        db.drop_snapshot(snap).unwrap().unwrap();
        db.drop_volume(other).unwrap().unwrap();
        assert_no_leak(&f, db);
    }
}

/// A [`MemDevice`] that remembers which pages were read.
struct ReadLog {
    device: Arc<MemDevice>,
    reads: Mutex<Vec<PageId>>,
}

impl PageDevice for ReadLog {
    fn read_page(&self, page_id: PageId) -> Result<Page> {
        self.reads.lock().push(page_id);
        self.device.read_page(page_id)
    }
    fn read_pages(&self, page_ids: &[PageId]) -> Result<Vec<Page>> {
        self.reads.lock().extend(page_ids);
        self.device.read_pages(page_ids)
    }
    fn read_page_unchecked(&self, page_id: PageId) -> Result<Page> {
        self.reads.lock().push(page_id);
        self.device.read_page_unchecked(page_id)
    }
    fn write_page(&self, page_id: PageId, page: &Page, class: IoLaneClass) -> Result<()> {
        self.device.write_page(page_id, page, class)
    }
    fn write_page_run_bytes(&self, start_page: PageId, bytes: &[u8]) -> Result<()> {
        self.device.write_page_run_bytes(start_page, bytes)
    }
    fn write_page_runs_parallel(&self, runs: Vec<(PageId, Vec<u8>)>) -> Result<()> {
        self.device.write_page_runs_parallel(runs)
    }
    fn write_sealed_page_runs(
        &self,
        pages: Vec<(PageId, Arc<Page>)>,
        class: IoLaneClass,
        priority: IoPriority,
    ) -> Result<()> {
        self.device.write_sealed_page_runs(pages, class, priority)
    }
    fn sync(&self) -> Result<()> {
        self.device.sync()
    }
    fn sync_all(&self) -> Result<()> {
        self.device.sync_all()
    }
    fn len_pages(&self) -> Result<u64> {
        self.device.len_pages()
    }
    fn ensure_covers(&self, target_pages: u64) -> Result<()> {
        self.device.ensure_covers(target_pages)
    }
    fn truncate_to(&self, pages: u64) -> Result<()> {
        self.device.truncate_to(pages)
    }
    fn punch_run(&self, start_page: PageId, count: usize) -> Result<()> {
        self.device.punch_run(start_page, count)
    }
    fn capacity_pages(&self) -> Option<u64> {
        self.device.capacity_pages()
    }
    fn attach_metrics(&self, metrics: Arc<crate::metrics::MetaMetrics>) {
        self.device.attach_metrics(metrics)
    }
}

/// Planning a drop reads index pages of the trees involved: no L2P leaf, and
/// nothing of a volume that cannot share pages. (What authoritative refcounts
/// have to give up first is in the leaves.)
#[test]
fn a_drop_reads_neither_leaves_nor_unrelated_volumes() {
    let (f, db) = Fixture::with_refcounts(false, 64, false);
    let [other, vol, single] = [(); 3].map(|_| db.create_volume().unwrap());
    map_leaves(&db, other, 1_000, 10_000);
    let other_snap = db.take_snapshot(other).unwrap();
    map_leaves(&db, other, 500, 20_000);
    map_leaves(&db, vol, 1_000, 30_000);
    let snap = db.take_snapshot(vol).unwrap();
    map_leaves(&db, vol, 700, 40_000);
    map_leaves(&db, single, 1_000, 50_000);
    db.flush().unwrap();
    drop(db);

    let device = Arc::new(ReadLog {
        device: f.pages.clone(),
        reads: Mutex::default(),
    });
    // Whatever follows starts with a cold cache.
    let db = Db::open_on_device_with_faults(
        f.cfg.clone(),
        f.faults.clone(),
        device.clone(),
        f.journal.clone(),
    )
    .unwrap();
    let manifest = db.manifest();
    let mut unrelated = vec![];
    for v in manifest.volumes.iter().filter(|v| v.ord == other) {
        unrelated.extend(v.l2p_shard_roots.iter());
    }
    for s in manifest.snapshots.iter().filter(|s| s.id == other_snap) {
        unrelated.extend(s.l2p_shard_roots.iter());
    }
    let unrelated = verify::reachable_l2p_pages(&db.page_store, &unrelated).unwrap();

    let reads_of = |drop: &dyn Fn() -> bool| {
        // Stops before the debug build's own full walk.
        f.faults
            .install(FaultPoint::DropBeforePublish, 1, FaultAction::Error);
        device.reads.lock().clear();
        assert!(drop());
        f.faults.clear();
        std::mem::take(&mut *device.reads.lock())
    };
    let mut index_pages = 0;
    for reads in [
        reads_of(&|| db.drop_snapshot(snap).is_err()),
        reads_of(&|| db.drop_volume(single).is_err()),
    ] {
        for pid in reads {
            assert!(!unrelated.contains(&pid), "read page {pid} of another volume");
            match db.page_store.read_page_unchecked(pid).unwrap().header() {
                Ok(h) if h.page_type == PageType::PagedLeaf => panic!("read leaf {pid}"),
                Ok(h) if h.page_type == PageType::PagedIndex => index_pages += 1,
                _ => {}
            }
        }
    }
    assert!(index_pages > 0, "the cache was not cold");
    db.drop_snapshot(snap).unwrap().unwrap();
    db.drop_volume(single).unwrap().unwrap();
    assert_no_leak(&f, db);
}

/// The background workers can move a volume's chain anchors until the cycle
/// that publishes holds the gate; the drop then plans again.
#[test]
fn a_volume_drop_follows_chains_that_move_under_it() {
    let (f, db) = Fixture::with_refcounts(false, 64, false);
    let source = db.create_volume().unwrap();
    let kept = map_leaves(&db, source, 30, 1_000);
    let snap = db.take_snapshot(source).unwrap();
    let clone = db.clone_volume(snap).unwrap();
    db.drop_snapshot(snap).unwrap().unwrap();
    for round in 2..6 {
        map_leaves(&db, clone, 30, 1_000 * round);
        db.flush().unwrap();
    }
    let tail = || {
        let manifest = db.manifest();
        let mut volumes = manifest.volumes.iter();
        volumes.find(|v| v.ord == clone).map(|v| v.page_live_list_tail_pid)
    };
    let before = tail().unwrap();
    f.faults
        .install(FaultPoint::DropBeforePublish, 1, FaultAction::Block);
    let dropper = std::thread::spawn({
        let db = db.clone();
        move || db.drop_volume(clone)
    });
    while f.faults.hits(FaultPoint::DropBeforePublish) == 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    db.test_run_livelist_condense(2).unwrap();
    assert_ne!(tail().unwrap(), before, "nothing was condensed");
    f.faults.release_block(FaultPoint::DropBeforePublish);
    finishes("drop_volume", move || dropper.join().unwrap())
        .unwrap()
        .unwrap();
    assert_volume(&db, source, &kept);
    assert_no_leak(&f, db);
}

/// A database without a commit, reopened: LSN 1 is still to come, and a page it
/// writes does not belong to a snapshot taken before.
#[test]
fn a_snapshot_older_than_the_first_commit_survives_it() {
    let (f, db) = Fixture::new(false, 64);
    db.flush().unwrap();
    drop(db);
    let db = f.reopen();
    let snap = db.take_snapshot(0).unwrap();
    let current = map_leaves(&db, 0, 20, 1_000);
    db.flush().unwrap();
    db.drain_deferred_reclaim_durable().unwrap();
    for lba in current.keys() {
        assert_eq!(db.snapshot_view(snap).unwrap().get(*lba).unwrap(), None);
    }
    db.drop_snapshot(snap).unwrap().unwrap();
    assert_volume(&db, 0, &current);
    assert_no_leak(&f, db);
}

/// Writers run on through the planning rounds, so each round has changes to
/// catch up with.
#[test]
fn drops_under_concurrent_writes() {
    for clones in [false, true] {
        let (f, db) = Fixture::new(true, 64);
        let vol = db.create_volume().unwrap();
        let mut current = map_leaves(&db, vol, 200, 1_000);
        let stop = Arc::new(AtomicBool::new(false));
        let writers: Vec<_> = (0..3u64)
            .map(|w| {
                let (db, stop) = (db.clone(), stop.clone());
                std::thread::spawn(move || {
                    let mut rng = ChaCha8Rng::seed_from_u64(w);
                    let mut written = Mappings::new();
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        let lba = rng.gen_range(0..400u64) * LEAF + w;
                        let pba = rng.gen_range(1_000..100_000);
                        remap(&db, vol, lba, pba);
                        written.insert(lba, pba);
                    }
                    written
                })
            })
            .collect();
        let mut rng = ChaCha8Rng::seed_from_u64(99);
        let mut snaps = Vec::new();
        for _ in 0..30 {
            snaps.push(db.take_snapshot(vol).unwrap());
            if clones && rng.gen_bool(0.3) {
                let clone = db.clone_volume(*snaps.last().unwrap()).unwrap();
                map_leaves(&db, clone, 20, 5_000);
                db.range_delete(clone, 0, Lba::MAX).unwrap();
                db.drop_volume(clone).unwrap().unwrap();
            }
            while snaps.len() > 3 {
                let snap = snaps.swap_remove(rng.gen_range(0..snaps.len()));
                db.drop_snapshot(snap).unwrap().unwrap();
            }
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for writer in writers {
            current.extend(writer.join().unwrap());
        }
        for snap in snaps {
            db.drop_snapshot(snap).unwrap().unwrap();
        }
        assert_volume(&db, vol, &current);
        assert_counts_below(&db, BLOCKS, "");
        let db = assert_no_leak(&f, db);
        assert_volume(&db, vol, &current);
    }
}

struct Model {
    /// The refcounts are exact, and a snapshot with clones stays.
    authoritative: bool,
    volumes: BTreeMap<VolumeOrdinal, Mappings>,
    /// In the order they were taken.
    snapshots: Vec<(SnapshotId, VolumeOrdinal, Mappings)>,
    /// `(clone, its source, the snapshot it came from)`, not promoted.
    clones: Vec<(VolumeOrdinal, VolumeOrdinal, SnapshotId)>,
}

impl Model {
    const BLOCKS: Pba = 2_000;

    fn check(&self, db: &Db) {
        assert!(db.volumes().iter().eq(self.volumes.keys()));
        for (&vol, mapped) in &self.volumes {
            assert_volume(db, vol, mapped);
        }
        for (snap, _, mapped) in &self.snapshots {
            assert_snapshot(db, *snap, mapped);
        }
        if self.authoritative {
            assert_counts_below(db, Self::BLOCKS, "");
        }
    }

    fn droppable(&self, vol: VolumeOrdinal) -> bool {
        vol != 0
            && self.snapshots.iter().all(|&(_, of, _)| of != vol)
            && self.clones.iter().all(|&(_, source, _)| source != vol)
    }

    fn drop_volume(&mut self, db: &Db, vol: VolumeOrdinal) {
        if self.authoritative {
            db.range_delete(vol, 0, Lba::MAX).unwrap();
        }
        db.drop_volume(vol).unwrap().unwrap();
        self.volumes.remove(&vol);
        self.clones.retain(|&(clone, ..)| clone != vol);
    }

    fn drop_some_snapshot(&mut self, db: &Db, rng: &mut ChaCha8Rng) {
        let at = rng.gen_range(0..self.snapshots.len());
        let snap = self.snapshots[at].0;
        let cloned = self.clones.iter().any(|&(.., source)| source == snap);
        if self.authoritative && cloned {
            assert!(db.drop_snapshot(snap).is_err());
        } else {
            db.drop_snapshot(snap).unwrap().unwrap();
            self.snapshots.remove(at);
        }
    }
}

/// Trees of different heights, empty and shared ones, snapshots without a
/// write in between, crashes: whatever is dropped, the rest keeps its content,
/// and once everything is dropped nothing is left behind.
#[test]
fn random_drops_leave_the_rest_intact() {
    for seed in 0..24u64 {
        let clones = seed % 3 != 0;
        let authoritative = seed % 4 >= 2;
        let (f, mut db) = Fixture::with_refcounts(seed % 2 == 1, 64, authoritative);
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let mut model = Model {
            authoritative,
            volumes: BTreeMap::from([(0, Mappings::new())]),
            snapshots: Vec::new(),
            clones: Vec::new(),
        };
        for step in 0..150 {
            let pick = rng.gen_range(0..model.volumes.len());
            let (&vol, mapped) = model.volumes.iter_mut().nth(pick).unwrap();
            match rng.gen_range(0..100) {
                0..=44 => {
                    let reach = [600, 1 << 16, 1 << 22, 1 << 34][rng.gen_range(0..4)];
                    for _ in 0..rng.gen_range(1..12) {
                        let (lba, pba) = (rng.gen_range(0..reach), rng.gen_range(1..Model::BLOCKS));
                        remap(&db, vol, lba, pba);
                        mapped.insert(lba, pba);
                    }
                }
                45..=52 => {
                    let start = rng.gen_range(0..600);
                    let end = start + (1 << rng.gen_range(0..36));
                    db.range_delete(vol, start, end).unwrap();
                    mapped.retain(|lba, _| !(start..end).contains(lba));
                }
                53..=67 => {
                    let mapped = mapped.clone();
                    let snap = db.take_snapshot(vol).unwrap();
                    model.snapshots.push((snap, vol, mapped));
                }
                68..=79 if !model.snapshots.is_empty() => model.drop_some_snapshot(&db, &mut rng),
                80..=84 if model.volumes.len() < 5 => {
                    let vol = db.create_volume().unwrap();
                    model.volumes.insert(vol, Mappings::new());
                }
                85..=89 if clones && model.volumes.len() < 6 && !model.snapshots.is_empty() => {
                    let at = rng.gen_range(0..model.snapshots.len());
                    let (snap, source, mapped) = model.snapshots[at].clone();
                    let clone = db.clone_volume(snap).unwrap();
                    model.volumes.insert(clone, mapped);
                    if !authoritative && rng.gen_bool(0.3) {
                        // Outlives its source, and nothing says who that was.
                        db.promote_volume(clone).unwrap();
                    } else {
                        model.clones.push((clone, source, snap));
                    }
                }
                90..=95 if model.droppable(vol) => model.drop_volume(&db, vol),
                96..=99 => {
                    db.flush().unwrap();
                    if rng.gen_bool(0.5) {
                        // Left to the journal.
                        let created = db.create_volume().unwrap();
                        model.volumes.insert(created, Mappings::new());
                    }
                    drop(db);
                    db = f.reopen();
                    model.check(&db);
                }
                _ => {}
            }
            if step % 25 == 0 {
                model.check(&db);
            }
        }
        model.check(&db);
        while !model.snapshots.is_empty() || model.volumes.len() > 1 {
            if !model.snapshots.is_empty() {
                model.drop_some_snapshot(&db, &mut rng);
            }
            let droppable = model.volumes.keys().copied().filter(|&v| model.droppable(v));
            if let Some(vol) = droppable.last() {
                model.drop_volume(&db, vol);
            }
            model.check(&db);
        }
        let db = assert_no_leak(&f, db);
        model.check(&db);
    }
}
