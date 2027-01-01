//! A journaled lifecycle op against everything that can go wrong around it: a
//! refused or failed append, a failure after its LSN is reserved, an older sync
//! cycle still running, a crash between the chunks of a long `range_delete`.
//!
//! A hang is a failure here, so whatever used to hang runs under a deadline.

use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::lifecycle_log::MemJournalDevice;
use crate::page_store::MemDevice;
use crate::testing::faults::FaultAction;

const CHUNK: Lba = crate::db::chunked::CHUNK_LBAS;

pub(super) fn lv(pba: Pba) -> L2pValue {
    let mut bytes = [0u8; crate::paged::format::LEAF_VALUE_SIZE];
    bytes[..8].copy_from_slice(&pba.to_be_bytes());
    bytes[crate::paged::format::LEAF_VALUE_SIZE - 1] = 1;
    L2pValue(bytes)
}

pub(super) fn remap(db: &Db, vol: VolumeOrdinal, lba: Lba, pba: Pba) {
    let mut tx = db.begin();
    tx.l2p_remap(vol, lba, lv(pba), None);
    tx.commit_with_outcomes().unwrap();
}

/// The meta LD setup of production: BFG threads, L2P buffer, rc authoritative.
/// Dropping the Db never checkpoints, so reopening the device is a crash.
pub(super) struct Fixture {
    pub(super) cfg: Config,
    pub(super) pages: Arc<MemDevice>,
    pub(super) journal: Arc<MemJournalDevice>,
    pub(super) faults: Arc<FaultController>,
    _dir: TempDir,
}

impl Fixture {
    pub(super) fn new(threads: bool, ring_blocks: u64) -> (Self, Arc<Db>) {
        Self::with_refcounts(threads, ring_blocks, true)
    }

    pub(super) fn with_refcounts(
        threads: bool,
        ring_blocks: u64,
        authoritative: bool,
    ) -> (Self, Arc<Db>) {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.shards_per_partition = 2;
        cfg.dedup_cuckoo_buckets = 256;
        cfg.async_reclaim_enabled = false;
        cfg.lineage_gc_enabled = false;
        cfg.l2p_writeback_enabled = false;
        cfg.livelist_condense_min_segments = 0;
        cfg.l2p_buffer_enabled = true;
        cfg.rc_authoritative_reclaim = authoritative;
        // Otherwise no test finds a lost page after a crash. Without authoritative
        // refcounts clones do lose some, see `clone_cow_pinners_from`.
        cfg.reclaim_orphans_on_open = !authoritative;
        cfg.bfg_threads_enabled = threads;
        // Only forced syncs roll a BFG.
        cfg.bfg_timeout_ms = 600_000;
        let fixture = Self {
            cfg,
            pages: Arc::new(MemDevice::new(16_384)),
            journal: Arc::new(MemJournalDevice::new(ring_blocks)),
            faults: FaultController::new(),
            _dir: dir,
        };
        let db = Db::create_on_device_with_faults(
            fixture.cfg.clone(),
            fixture.faults.clone(),
            fixture.pages.clone(),
            fixture.journal.clone(),
        )
        .unwrap();
        (fixture, db)
    }

    pub(super) fn reopen(&self) -> Arc<Db> {
        self.faults.clear();
        self.open(self.pages.clone(), self.journal.clone())
    }

    /// What a crash at this moment would leave, recovered. The Db goes on.
    pub(super) fn open_crashed_copy(&self) -> Arc<Db> {
        let (journal, pages) = self.journal.copy_with(|| self.pages.copy());
        self.open(Arc::new(pages), Arc::new(journal))
    }

    fn open(&self, pages: Arc<MemDevice>, journal: Arc<MemJournalDevice>) -> Arc<Db> {
        Db::open_on_device_with_faults(self.cfg.clone(), self.faults.clone(), pages, journal)
            .unwrap()
    }
}

/// Run `op` on its own thread and panic if it does not return in time.
pub(super) fn finishes<T: Send + 'static>(what: &str, op: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let _ = tx.send(op());
    });
    let out = rx
        .recv_timeout(Duration::from_secs(20))
        .unwrap_or_else(|_| panic!("{what} hangs"));
    worker.join().unwrap();
    out
}

fn assert_rc_exact(db: &Db) {
    let audit = db.audit_refcounts(16).unwrap();
    assert!(audit.is_clean(), "{audit:?}");
}

/// Append records until the ring has no room for another one.
pub(super) fn fill_journal(db: &Db, vol: VolumeOrdinal) {
    for _ in 0..16 {
        match db.test_commit_promotion_chunk(vol, vec![], None) {
            Ok(()) => {}
            Err(MetaDbError::OutOfSpace) => return,
            Err(other) => panic!("{other}"),
        }
    }
    panic!("the ring never filled");
}

/// A record the journal refuses up front costs nothing: the engine goes on.
#[test]
fn a_refused_append_leaves_the_engine_usable() {
    let (_f, db) = Fixture::new(false, 64);
    let vol = db.create_volume().unwrap();
    // One journal block is 4 KiB and the ring holds 64: this record cannot fit.
    let err = db
        .test_commit_promotion_chunk(vol, vec![7; 64 * 512], None)
        .unwrap_err();
    assert!(matches!(err, MetaDbError::InvalidArgument(_)), "{err}");
    let after = finishes("create_volume after a refused append", {
        let db = db.clone();
        move || db.create_volume()
    });
    remap(&db, after.unwrap(), 1, 100);
    db.flush().unwrap();
    assert_rc_exact(&db);
}

/// Same for a full ring, which one checkpoint empties again.
#[test]
fn a_full_journal_leaves_the_engine_usable() {
    let (f, db) = Fixture::new(false, 4);
    let vol = db.create_volume().unwrap();
    db.flush().unwrap();
    for lba in 0..8 {
        remap(&db, vol, lba, 100 + lba);
    }
    fill_journal(&db, vol);
    // `range_delete` holds no gate between its attempts, so it can checkpoint
    // the ring empty by itself.
    finishes("range_delete on a full journal", {
        let db = db.clone();
        move || db.range_delete(vol, 0, 4)
    })
    .unwrap();
    assert_rc_exact(&db);
    db.flush().unwrap();
    drop(db);
    let db = f.reopen();
    for lba in 0..8 {
        assert_eq!(db.get(vol, lba).unwrap().is_some(), lba >= 4, "lba {lba}");
    }
    assert_rc_exact(&db);
}

#[test]
fn volumes_are_created_cloned_and_promoted_on_a_full_journal() {
    for (threads, authoritative) in [(false, false), (false, true), (true, false), (true, true)] {
        let (f, db) = Fixture::with_refcounts(threads, 4, authoritative);
        let vol = db.create_volume().unwrap();
        remap(&db, vol, 1, 100);
        let snap = db.take_snapshot(vol).unwrap();
        fill_journal(&db, vol);
        let clone = finishes("clone_volume on a full journal", {
            let db = db.clone();
            move || db.clone_volume(snap)
        });
        let clone = clone.unwrap();
        fill_journal(&db, vol);
        let created = finishes("create_volume on a full journal", {
            let db = db.clone();
            move || db.create_volume()
        });
        let created = created.unwrap();
        fill_journal(&db, vol);
        let promoted = finishes("promote_volume on a full journal", {
            let db = db.clone();
            move || db.promote_volume(clone)
        });
        assert_eq!(promoted.is_err(), authoritative);
        // Counted once either way: by the promotion, or by the mapping the
        // clone inherited.
        assert_eq!(db.get_refcount(100).unwrap(), 1);
        drop(db);
        let db = f.reopen();
        assert_eq!(db.volumes(), vec![0, vol, clone, created]);
        assert_eq!(db.get(clone, 1).unwrap(), Some(lv(100)));
        assert_eq!(db.get_refcount(100).unwrap(), 1);
    }
}

/// An append that fails at the device may be durable, so nothing may apply
/// after it: later ops fail at once instead of waiting for its LSN.
#[test]
fn a_failed_append_fences_and_a_restart_recovers() {
    let (f, db) = Fixture::new(false, 64);
    let vol = db.create_volume().unwrap();
    remap(&db, vol, 1, 100);
    db.flush().unwrap();
    f.faults
        .install(FaultPoint::LifecycleAppend, 1, FaultAction::Error);
    assert!(db.range_delete(vol, 0, 8).is_err());
    assert_eq!(db.get(vol, 1).unwrap(), Some(lv(100)));
    let later = finishes("a lifecycle op after a failed append", {
        let db = db.clone();
        move || db.create_volume().map(|_| ())
    });
    assert!(later.is_err());
    drop(db);
    let db = f.reopen();
    assert_eq!(db.get(vol, 1).unwrap(), Some(lv(100)));
    db.range_delete(vol, 0, 8).unwrap();
    assert_eq!(db.get(vol, 1).unwrap(), None);
    assert_rc_exact(&db);
}

/// An op that fails between its record and its LSN completion must not strand
/// the ops behind it, and its durable record is replayed by the next open —
/// also when a checkpoint was published in between.
#[test]
fn an_op_failing_after_its_record_fences_and_is_replayed() {
    for point in [
        FaultPoint::CommitPostWalBeforeApply,
        FaultPoint::CommitPostApplyBeforeLsnBump,
    ] {
        for checkpoint in [false, true] {
            let (f, db) = Fixture::new(false, 64);
            let vol = db.create_volume().unwrap();
            remap(&db, vol, 1, 100);
            db.flush().unwrap();
            f.faults.install(point, 1, FaultAction::Error);
            assert!(db.range_delete(vol, 0, 8).is_err());
            let later = finishes("a lifecycle op after a failed one", {
                let db = db.clone();
                move || db.create_volume().map(|_| ())
            });
            assert!(later.is_err(), "{point:?}");
            if checkpoint {
                let _ = db.flush();
            }
            drop(db);
            let db = f.reopen();
            assert_eq!(db.get(vol, 1).unwrap(), None, "{point:?} {checkpoint}");
            assert_rc_exact(&db);
        }
    }
}

/// Run `op` while the cycle of the previous BFG is held after its sample, let
/// that cycle publish, crash, reopen.
fn reopen_after_op_during_publish<T>(
    f: &Fixture,
    db: Arc<Db>,
    op: impl FnOnce(&Db) -> T,
) -> (T, Arc<Db>) {
    let point = FaultPoint::DeadListPostSegWriteBeforeManifest;
    f.faults.install(point, 1, FaultAction::Block);
    let flusher = std::thread::spawn({
        let db = db.clone();
        move || db.flush()
    });
    while f.faults.hits(point) == 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    let out = op(&db);
    f.faults.release_block(point);
    flusher.join().unwrap().unwrap();
    drop(db);
    (out, f.reopen())
}

/// The manifest of BFG N must not claim a discard that was applied in N + 1:
/// its effects are not in it.
#[test]
fn a_discard_applied_while_an_older_group_publishes_survives_a_crash() {
    let (f, db) = Fixture::new(true, 64);
    let vol = db.create_volume().unwrap();
    for lba in 0..16 {
        remap(&db, vol, lba, 100 + lba);
    }
    let (_, db) =
        reopen_after_op_during_publish(&f, db, |db| db.range_delete(vol, 0, 8).unwrap());
    for lba in 0..16 {
        assert_eq!(db.get(vol, lba).unwrap().is_some(), lba >= 8, "lba {lba}");
    }
    assert_rc_exact(&db);
}

/// Same for a clone: the volume list of manifest N was sampled without it.
#[test]
fn a_clone_made_while_an_older_group_publishes_survives_a_crash() {
    let (f, db) = Fixture::new(true, 64);
    let vol = db.create_volume().unwrap();
    remap(&db, vol, 1, 100);
    let snap = db.take_snapshot(vol).unwrap();
    remap(&db, vol, 2, 200);
    let (clone, db) =
        reopen_after_op_during_publish(&f, db, |db| db.clone_volume(snap).unwrap());
    assert!(db.volumes().contains(&clone), "{:?}", db.volumes());
    assert_eq!(db.get(clone, 1).unwrap(), Some(lv(100)));
}

/// The embedder drops what the manifest claims from its own journal. So a frontier that it
/// publishes while an older group is on its way to the disk is for the next manifest.
#[test]
fn a_buffer_frontier_published_during_a_sync_waits_for_its_own_group() {
    let (f, db) = Fixture::new(true, 64);
    let vol = db.create_volume().unwrap();
    remap(&db, vol, 1, 100);
    db.set_buffer_applied_watermark(1);
    let (_, db) = reopen_after_op_during_publish(&f, db, |db| {
        remap(db, vol, 2, 200);
        db.set_buffer_applied_watermark(2);
    });
    assert_eq!(db.get(vol, 1).unwrap(), Some(lv(100)));
    assert_eq!(db.get(vol, 2).unwrap(), None, "the crash was before its group was synced");
    assert_eq!(db.durable_buffer_applied_watermark(), 1);

    remap(&db, vol, 2, 200);
    db.set_buffer_applied_watermark(2);
    db.flush().unwrap();
    assert_eq!(db.durable_buffer_applied_watermark(), 2);
}

/// The refcounts of what a discard unmaps may still be in segments when it is replayed. A
/// decref that does not see them is dropped, and the block is never free again.
#[test]
fn a_replayed_discard_takes_the_references_that_are_in_segments() {
    let (mut f, db) = Fixture::new(true, 64);
    f.cfg.rc_checkpoint_streaming_enabled = true;
    f.cfg.rc_delta_run_persist_enabled = true;
    f.cfg.rc_condense_interval_cycles = 1_000_000;
    drop(db);
    let db = f.reopen();
    let vol = db.create_volume().unwrap();
    for round in 0..3 {
        for lba in 0..300 {
            remap(&db, vol, lba, 1000 + lba * 500 + round);
        }
        db.flush().unwrap();
    }
    assert!(db.manifest().refcount_delta_run_heads.iter().any(|head| *head != crate::types::NULL_PAGE));
    db.range_delete(vol, 0, 200).unwrap();
    drop(db);

    for _ in 0..2 {
        let db = f.reopen();
        assert_eq!(db.get(vol, 199).unwrap(), None);
        assert_eq!(db.get_refcount(1000 + 199 * 500 + 2).unwrap(), 0);
        assert_eq!(db.get_refcount(1000 + 200 * 500 + 2).unwrap(), 1);
        assert_rc_exact(&db);
    }
}

/// Nothing is durable whose data may still be in the cache of a disk.
#[test]
fn a_sync_flushes_the_data_of_its_group_first() {
    use std::sync::atomic::{AtomicU64, Ordering};
    for threads in [false, true] {
        let (f, db) = Fixture::new(threads, 64);
        let vol = db.create_volume().unwrap();
        db.flush().unwrap();
        // What has been written, and what of it has been flushed.
        let written = Arc::new(AtomicU64::new(0));
        let flushed = Arc::new(AtomicU64::new(0));
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (now, up_to, failing) = (written.clone(), flushed.clone(), fail.clone());
        db.flush_data_before_sync(Arc::new(move || {
            if failing.load(Ordering::SeqCst) {
                return Err(std::io::Error::other("no flush").into());
            }
            up_to.store(now.load(Ordering::SeqCst), Ordering::SeqCst);
            Ok(())
        }));
        for lba in 1..5 {
            written.store(lba, Ordering::SeqCst);
            remap(&db, vol, lba, 100 + lba);
            assert_eq!(f.open_crashed_copy().get(vol, lba).unwrap(), None);
            db.flush().unwrap();
            assert_eq!(flushed.load(Ordering::SeqCst), lba);
            assert_eq!(f.open_crashed_copy().get(vol, lba).unwrap(), Some(lv(100 + lba)));
        }
        fail.store(true, Ordering::SeqCst);
        remap(&db, vol, 5, 105);
        assert!(db.flush().is_err());
        assert_eq!(f.open_crashed_copy().get(vol, 5).unwrap(), None);
    }
}

/// A discard must not reach the manifest of an older BFG without its decrefs
/// either: that cycle has not sampled the trees yet when the discard runs.
#[test]
fn a_discard_during_an_unsampled_cycle_keeps_its_refcounts() {
    let (f, db) = Fixture::new(true, 64);
    let vol = db.create_volume().unwrap();
    for lba in 0..16 {
        remap(&db, vol, lba, 100 + lba);
    }
    // The cycle drains the dedup index first, before it folds or samples.
    let cycle_pin = db.dedup_index.ckpt_lock();
    let running = db.bfg.open_bfg();
    let flusher = std::thread::spawn({
        let db = db.clone();
        move || db.flush()
    });
    while db.bfg.snapshot().syncing_bfg != Some(running) {
        std::thread::sleep(Duration::from_millis(1));
    }
    remap(&db, vol, 20, 900);
    db.range_delete(vol, 0, 8).unwrap();
    drop(cycle_pin);
    flusher.join().unwrap().unwrap();
    assert_rc_exact(&db);
    drop(db);
    let db = f.reopen();
    for lba in 0..16 {
        assert_eq!(db.get(vol, lba).unwrap().is_some(), lba >= 8, "lba {lba}");
    }
    assert_rc_exact(&db);
}

/// Mappings in four far-apart chunks, one of them reached only through the L2P
/// buffer; `end` is the whole address space.
fn sparse_volume(db: &Db) -> (VolumeOrdinal, Vec<Lba>) {
    let vol = db.create_volume().unwrap();
    let lbas = vec![5, CHUNK - 1, 3 * CHUNK + 7, 10 * CHUNK, 1 << 38];
    for (i, &lba) in lbas[..4].iter().enumerate() {
        remap(db, vol, lba, 100 + i as Pba);
    }
    db.flush().unwrap();
    remap(db, vol, 1 << 38, 104);
    (vol, lbas)
}

#[test]
fn range_delete_walks_a_sparse_volume_in_chunks() {
    for threads in [false, true] {
        let (f, db) = Fixture::new(threads, 64);
        let (vol, lbas) = sparse_volume(&db);
        let before = db.metrics_snapshot();
        finishes("range_delete to the end of the address space", {
            let db = db.clone();
            move || db.range_delete(vol, 6, Lba::MAX)
        })
        .unwrap();
        let after = db.metrics_snapshot();
        assert_eq!(after.range_delete_chunks - before.range_delete_chunks, 4);
        assert_eq!(
            after.range_delete_captured_entries - before.range_delete_captured_entries,
            4
        );
        let check = |db: &Db| {
            for &lba in &lbas {
                assert_eq!(db.get(vol, lba).unwrap().is_some(), lba == 5, "lba {lba}");
            }
            assert_rc_exact(db);
        };
        check(&db);
        // Nothing mapped is nothing journaled.
        let seq = db.lifecycle_applied_watermark();
        db.range_delete(vol, 6, Lba::MAX).unwrap();
        assert_eq!(db.lifecycle_applied_watermark(), seq);
        drop(db);
        check(&f.reopen());
    }
}

/// A crash between two chunks leaves the finished ones deleted and the rest
/// mapped, with exact refcounts, and the same call completes it.
#[test]
fn range_delete_resumes_after_a_crash_between_chunks() {
    for threads in [false, true] {
        for (point, hit, deleted) in [
            // Chunk 2 refused before its record: only chunk 1 happened.
            (FaultPoint::LifecycleAppend, 2, 1),
            // Chunk 2 recorded but not applied: replay finishes it.
            (FaultPoint::CommitPostWalBeforeApply, 2, 2),
            (FaultPoint::CommitPostApplyBeforeLsnBump, 3, 3),
        ] {
            let (f, db) = Fixture::new(threads, 64);
            let (vol, lbas) = sparse_volume(&db);
            db.flush().unwrap();
            f.faults.install(point, hit, FaultAction::Error);
            assert!(db.range_delete(vol, 6, Lba::MAX).is_err());
            drop(db);
            let db = f.reopen();
            for (i, &lba) in lbas.iter().enumerate() {
                let gone = (1..=deleted).contains(&i);
                assert_eq!(db.get(vol, lba).unwrap().is_none(), gone, "{point:?} lba {lba}");
            }
            assert_rc_exact(&db);
            db.range_delete(vol, 6, Lba::MAX).unwrap();
            for &lba in &lbas {
                assert_eq!(db.get(vol, lba).unwrap().is_some(), lba == 5);
            }
            assert_rc_exact(&db);
        }
    }
}

/// More chunks than the journal has room for: the call checkpoints in between,
/// which it can only do because it holds no gate there.
#[test]
fn range_delete_outlives_a_small_journal() {
    for threads in [false, true] {
        let (_f, db) = Fixture::new(threads, 4);
        let vol = db.create_volume().unwrap();
        for i in 0..12 {
            remap(&db, vol, i * CHUNK, 100 + i);
        }
        db.flush().unwrap();
        finishes("range_delete over a small journal", {
            let db = db.clone();
            move || db.range_delete(vol, 0, 12 * CHUNK)
        })
        .unwrap();
        assert!((0..12).all(|i| db.get(vol, i * CHUNK).unwrap().is_none()));
        assert_rc_exact(&db);
    }
}

/// A fold holds the lock of an L2P tree for as long as it has leaves to read. A
/// step of `range_delete` has all commits stopped, so it must not wait for that,
/// not even to find out which blocks a snapshot still needs.
#[test]
fn range_delete_does_not_wait_for_a_fold() {
    let (f, db) = Fixture::new(false, 64);
    let vol = db.create_volume().unwrap();
    for lba in 0..400 {
        remap(&db, vol, lba, 1_000 + lba);
    }
    let snap = db.take_snapshot(vol).unwrap();
    for lba in 200..600 {
        remap(&db, vol, lba, 2_000 + lba);
    }
    db.flush().unwrap();

    let volume = db.volume(vol).unwrap();
    let folding: Vec<_> = volume.shards.iter().map(|shard| shard.tree.write()).collect();
    finishes("range_delete during a fold", {
        let db = db.clone();
        move || db.range_delete(vol, 0, 600)
    })
    .unwrap();
    drop(folding);
    let check = |db: &Db| {
        assert!((0..600).all(|lba| db.get(vol, lba).unwrap().is_none()));
        let view = db.snapshot_view(snap).unwrap();
        for lba in 0..600 {
            let expected = (lba < 400).then_some(1_000 + lba);
            let found = view.get(lba).unwrap().map(|value| value.head_pba());
            assert_eq!(found, expected, "lba {lba}");
            for (pba, live) in [(1_000 + lba, lba < 400), (2_000 + lba, false)] {
                assert_eq!(db.get_refcount(pba).unwrap(), u32::from(live), "pba {pba}");
            }
        }
    };
    check(&db);
    db.flush().unwrap();
    drop(db);
    check(&f.reopen());
}

/// A checkpoint is due after many mappings were given up, whoever did that. What others
/// wrote does not count: a TRIM on a busy volume would force one each time.
#[test]
fn range_delete_forces_a_checkpoint_only_for_what_it_gave_up() {
    const MAPPINGS: Lba = 1_100_000;
    const TRIM: Lba = CHUNK / 4;
    let mut cfg = Fixture::new(true, 64).0.cfg;
    cfg.l2p_buffer_soft_entries = usize::MAX;
    let pages = Arc::new(MemDevice::new(65_536));
    let journal = Arc::new(MemJournalDevice::new(256));
    let db = Db::create_on_device_with_faults(cfg, FaultController::new(), pages, journal).unwrap();
    let vol = db.create_volume().unwrap();
    for start in (0..MAPPINGS).step_by(10_000) {
        let mut tx = db.begin();
        for from in (start..start + 10_000).step_by(1_000) {
            let values = (from..from + 1_000).map(|lba| lv(1_000 + lba)).collect();
            tx.l2p_remap_range(vol, from, values);
        }
        tx.commit_with_outcomes().unwrap();
    }

    let before = db.bfg.open_bfg();
    db.range_delete(vol, 0, TRIM).unwrap();
    assert_eq!(db.bfg.open_bfg(), before, "a small TRIM forced a checkpoint");
    for start in (TRIM..MAPPINGS).step_by(TRIM as usize) {
        db.range_delete(vol, start, (start + TRIM).min(MAPPINGS)).unwrap();
    }
    assert!(db.bfg.wait_until_synced(before));
    assert_eq!(db.bfg.open_bfg(), before + 1, "one is due after {MAPPINGS} mappings");
}

/// Without BFG threads whoever needs a sync cycle runs it, and `range_delete`
/// and the drops need some while they hold no gate.
#[test]
fn callers_take_turns_at_syncing_without_bfg_threads() {
    let (_f, db) = Fixture::new(false, 64);
    let volumes: Vec<_> = (0..4).map(|_| db.create_volume().unwrap()).collect();
    finishes("concurrent flushes", {
        let db = db.clone();
        move || {
            std::thread::scope(|scope| {
                for &vol in &volumes {
                    let db = &db;
                    scope.spawn(move || {
                        for i in 0..40 {
                            remap(db, vol, i, 1_000 * Pba::from(vol) + i);
                            db.flush().unwrap();
                        }
                        let snap = db.take_snapshot(vol).unwrap();
                        db.drop_snapshot(snap).unwrap().unwrap();
                        db.drop_volume(vol).unwrap().unwrap();
                    });
                }
            })
        }
    });
    db.flush().unwrap();
}
