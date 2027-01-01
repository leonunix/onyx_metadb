//! Refcounts with snapshots and clones around: a block's count is the number of
//! distinct mappings to it, whoever holds them, so that it falls to zero exactly
//! when the last of volume head, snapshots and clones lets go.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rand::{Rng, SeedableRng, rngs::StdRng};

use super::lifecycle_commit::Fixture;
use super::*;
use crate::paged::read_view::ReadView;
use crate::testing::faults::FaultAction;

/// Few blocks, so that most of them are shared.
const BLOCKS: Pba = 200;
const CHUNK: Lba = crate::db::chunked::CHUNK_LBAS;

fn value(pba: Pba, tag: u32) -> L2pValue {
    let mut value = L2pValue::ZERO;
    value.0[..8].copy_from_slice(&pba.to_be_bytes());
    // Any 32 bits go there: the checksum.
    value.0[21..25].copy_from_slice(&tag.to_be_bytes());
    value
}

fn write(db: &Db, vol: VolumeOrdinal, mappings: &[(Lba, Pba)], tag: u32) {
    let mut tx = db.begin();
    for &(lba, pba) in mappings {
        tx.l2p_remap(vol, lba, value(pba, tag), None);
    }
    tx.commit_with_outcomes().unwrap();
}

/// LBAs in a few leaves of three chunks.
fn random_lba(rng: &mut StdRng) -> Lba {
    rng.gen_range(0..3) * CHUNK + rng.gen_range(0..700)
}

/// Every block's count, from what is mapped. A snapshot on its way out counts
/// from its cursor on.
fn mapped_counts(db: &Db) -> BTreeMap<Pba, u32> {
    let snapshots = db.snapshots();
    let map_of = |snapshot: &SnapshotEntry| {
        let mut map = BTreeMap::new();
        for &root in &snapshot.l2p_shard_roots {
            let view = ReadView::of_durable_root(root, &db.page_cache).unwrap();
            let all = snapshot.released_below..Lba::MAX;
            view.for_each_not_in(&all, &[], |lba, value| {
                map.insert(lba, value.with_seq(0)); // see `is_same_mapping`
                Ok(())
            })
            .unwrap();
        }
        map
    };
    let mut mappings = BTreeSet::new();
    for vol in db.volumes_snapshot() {
        let own = snapshots.iter().filter(|s| s.vol_ord == vol.ord).map(map_of);
        let head = db.range_current(vol.ord, ..).unwrap().map(|r| r.unwrap());
        let head = head.map(|(lba, value)| (lba, value.with_seq(0))).collect();
        let source = snapshots.iter().find(|s| Some(s.id) == vol.source_snapshot());
        let inherited = source.map(map_of).unwrap_or_default();
        for map in own.chain([head]) {
            for (lba, value) in map {
                if inherited.get(&lba) != Some(&value) {
                    mappings.insert((vol.ord, lba, value.0));
                }
            }
        }
    }
    let mut counts = BTreeMap::new();
    for (_, _, value) in mappings {
        *counts.entry(L2pValue(value).head_pba()).or_default() += 1;
    }
    counts
}

fn stored_counts(db: &Db) -> BTreeMap<Pba, u32> {
    stored_counts_below(db, BLOCKS)
}

fn stored_counts_below(db: &Db, end: Pba) -> BTreeMap<Pba, u32> {
    let blocks: Vec<Pba> = (0..end).collect();
    let counts = db.multi_get_refcount_consistent(&blocks).unwrap();
    blocks.into_iter().zip(counts).filter(|&(_, count)| count > 0).collect()
}

fn assert_counts(db: &Db, when: &str) {
    assert_counts_below(db, BLOCKS, when);
}

/// For a test that maps blocks up to `end`.
pub(super) fn assert_counts_below(db: &Db, end: Pba, when: &str) {
    assert_eq!(stored_counts_below(db, end), mapped_counts(db), "{when}");
    let audit = db.audit_refcounts(4).unwrap();
    assert!(audit.is_clean(), "{when}: {audit:?}");
}

fn volume_with_clone(db: &Db) -> (VolumeOrdinal, SnapshotId, VolumeOrdinal) {
    let vol = db.create_volume().unwrap();
    write(db, vol, &[(0, 10), (1, 11), (2, 12), (3, 12)], 1);
    let snapshot = db.take_snapshot(vol).unwrap();
    let clone = db.clone_volume(snapshot).unwrap();
    (vol, snapshot, clone)
}

#[test]
fn a_clone_gives_up_only_what_it_wrote_itself() {
    let (_f, db) = Fixture::new(false, 64);
    let (_, _, clone) = volume_with_clone(&db);
    write(&db, clone, &[(0, 20)], 2);
    write(&db, clone, &[(0, 21)], 3);
    db.range_delete(clone, 1, 3).unwrap();
    db.delete(clone, 3).unwrap();
    assert_eq!(
        stored_counts(&db),
        BTreeMap::from([(10, 1), (11, 1), (12, 2), (21, 1)]),
    );
    assert_counts(&db, "after the clone's writes");
}

/// One batch writes an LBA more than once, and puts back what a snapshot has.
#[test]
fn a_batch_counts_each_mapping_a_snapshot_has_once() {
    let (_f, db) = Fixture::new(false, 64);
    let vol = db.create_volume().unwrap();
    // With a birth LSN, a mapping put back is the same one.
    let [first, second, third, fourth] = [10, 11, 12, 13].map(|pba| value(pba, 1).with_birth_lsn(1));
    let mut tx = db.begin();
    for (lba, value) in (0..).zip([first, second, third, fourth]) {
        tx.l2p_remap(vol, lba, value, None);
    }
    tx.commit_with_outcomes().unwrap();
    db.take_snapshot(vol).unwrap();
    assert!(!db.batch_uses_serial_apply(&[WalOp::L2pDelete { vol_ord: vol, lba: 0 }]));

    let mut tx = db.begin();
    // Away from the snapshot's mapping and back.
    tx.l2p_remap(vol, 0, value(20, 2), None);
    tx.l2p_remap(vol, 0, first, None);
    // Back, and away again.
    tx.delete(vol, 1);
    tx.insert(vol, 1, second);
    tx.l2p_remap(vol, 1, value(21, 2), None);
    // The mapping the volume has anyway.
    tx.l2p_remap(vol, 2, third, None);
    tx.l2p_remap(vol, 3, value(23, 2), None);
    tx.l2p_remap(vol, 3, value(24, 2), None);
    tx.commit_with_outcomes().unwrap();
    let held = [(10, 1), (11, 1), (12, 1), (13, 1)];
    let own = [(21, 1), (24, 1)];
    assert_eq!(stored_counts(&db), BTreeMap::from_iter(held.into_iter().chain(own)));
    assert_counts(&db, "after the batch");

    let mut freed = db.drop_snapshot(db.snapshots()[0].id).unwrap().unwrap().freed_pbas;
    freed.sort_unstable();
    assert_eq!(freed, [11, 13]);
    assert_counts(&db, "after dropping the snapshot");
}

#[test]
fn dropping_a_snapshot_frees_what_only_it_held() {
    let (_f, db) = Fixture::new(false, 64);
    let vol = db.create_volume().unwrap();
    let far = 5 * CHUNK;
    write(&db, vol, &[(0, 10), (1, 11), (2, 12), (far, 13), (far + 1, 14)], 1);
    let first = db.take_snapshot(vol).unwrap();
    write(&db, vol, &[(0, 20), (far, 23)], 2);
    let second = db.take_snapshot(vol).unwrap();
    write(&db, vol, &[(1, 21), (far, 33)], 3);
    db.delete(vol, 2).unwrap();

    // 11 and 12 are in the second one too.
    let mut freed = Vec::new();
    let mut report = |batch| {
        freed.extend(batch);
        Ok(())
    };
    db.drop_snapshot_with(first, &mut report).unwrap().unwrap();
    let heads: Vec<Pba> = freed.iter().map(|&(pba, _)| pba).collect();
    assert_eq!(heads, [10, 13]);
    assert!(freed.iter().all(|(pba, value)| value.head_pba() == *pba));
    assert_counts(&db, "after the first drop");

    let mut freed = db.drop_snapshot(second).unwrap().unwrap().freed_pbas;
    freed.sort_unstable();
    assert_eq!(freed, [11, 12, 23]);
    assert_counts(&db, "after the second drop");
    assert!(db.drop_snapshot(second).unwrap().is_none());
}

/// The leaf of the volume raises the sequence number of LBA 0 when it takes in
/// one that is far ahead, the leaf of the snapshot does not. It is the same
/// mapping all the same.
#[test]
fn a_raised_sequence_number_does_not_hide_what_a_snapshot_holds() {
    for overwrite in [false, true] {
        let (_f, db) = Fixture::new(false, 64);
        let vol = db.create_volume().unwrap();
        let write = |mappings: &[(Lba, Pba)], tag, seq| {
            let mut tx = db.begin();
            for &(lba, pba) in mappings {
                tx.l2p_remap(vol, lba, value(pba, tag).with_seq(seq), None);
            }
            tx.commit_with_outcomes().unwrap();
            db.flush().unwrap();
        };
        write(&[(0, 10), (1, 11)], 1, 5);
        let snapshot = db.take_snapshot(vol).unwrap();
        let raised = crate::seq_clamps();
        write(&[(1, 21)], 2, 1 << 33);
        assert!(crate::seq_clamps() > raised, "self-proof");
        assert_counts(&db, "with another number in the snapshot");

        let freed = if overwrite {
            write(&[(0, 20)], 3, (1 << 33) + 1);
            assert_counts(&db, "after overwriting it");
            assert_eq!(db.get_refcount(10).unwrap(), 1);
            vec![10, 11]
        } else {
            vec![11]
        };
        let mut found = db.drop_snapshot(snapshot).unwrap().unwrap().freed_pbas;
        found.sort_unstable();
        assert_eq!(found, freed);
        assert_counts(&db, "after dropping the snapshot");
        assert!(db.audit_refcounts(4).unwrap().is_clean());
    }
}

#[test]
fn a_snapshot_with_clones_is_not_dropped() {
    let (_f, db) = Fixture::new(false, 64);
    let (vol, snapshot, clone) = volume_with_clone(&db);
    write(&db, vol, &[(0, 20)], 2);
    let err = db.drop_snapshot(snapshot).unwrap_err();
    assert!(matches!(err, MetaDbError::InvalidArgument(_)), "{err}");
    assert_eq!(db.clones_of_snapshot(snapshot), [clone]);

    db.range_delete(clone, 0, Lba::MAX).unwrap();
    db.drop_volume(clone).unwrap().unwrap();
    assert_eq!(db.drop_snapshot(snapshot).unwrap().unwrap().freed_pbas, [10]);
    assert_counts(&db, "after dropping clone and snapshot");
}

/// Wherever it stops, the same call finishes the job, nothing is counted down
/// twice, and in between the snapshot serves nothing.
/// Nothing is committed between the two, so their `created_lsn` is the same.
#[test]
fn a_clone_depends_on_the_snapshot_it_was_made_from_only() {
    let (f, mut db) = Fixture::new(false, 64);
    let vol = db.create_volume().unwrap();
    write(&db, vol, &[(0, 10), (1, 11)], 1);
    let snapshots = [(); 3].map(|()| db.take_snapshot(vol).unwrap());
    let clone = db.clone_volume(snapshots[1]).unwrap();
    write(&db, clone, &[(0, 20)], 2);
    db.drop_snapshot(snapshots[0]).unwrap().unwrap();
    for _ in 0..2 {
        assert_eq!(db.clones_of_snapshot(snapshots[1]), [clone]);
        assert!(db.clones_of_snapshot(snapshots[2]).is_empty());
        assert_counts(&db, "with the clone");
        db.flush().unwrap();
        drop(db);
        db = f.reopen();
    }
    db.drop_snapshot(snapshots[2]).unwrap().unwrap();
    assert!(db.drop_snapshot(snapshots[1]).is_err());
    assert_counts(&db, "after the drops");
}

#[test]
fn an_interrupted_drop_is_finished_by_the_next() {
    for point in [
        FaultPoint::CommitPostWalBeforeApply,
        FaultPoint::CommitPostApplyBeforeLsnBump,
    ] {
        for step in 1..=3 {
            let (f, db) = Fixture::new(false, 64);
            let vol = db.create_volume().unwrap();
            let lbas = [0, 1, CHUNK, CHUNK + 1, 2 * CHUNK, 2 * CHUNK + 1];
            write(&db, vol, &lbas.map(|lba| (lba, 10 + lba / CHUNK)), 1);
            let snapshot = db.take_snapshot(vol).unwrap();
            write(&db, vol, &lbas.map(|lba| (lba, 20 + lba / CHUNK)), 2);
            db.flush().unwrap();

            f.faults.install(point, step, FaultAction::Error);
            db.drop_snapshot(snapshot).unwrap_err();
            drop(db);
            let db = f.reopen();
            assert_counts(&db, "after the crash");
            assert_eq!(db.snapshots()[0].released_below, (step - 1) * CHUNK + CHUNK);
            assert!(db.snapshot_view(snapshot).is_none());
            db.clone_volume(snapshot).unwrap_err();
            db.restore_volume_to_snapshot(snapshot).unwrap_err();
            db.diff_with_current(snapshot).unwrap_err();

            // Overwrites on both sides of the cursor.
            write(&db, vol, &lbas.map(|lba| (lba, 30 + lba / CHUNK)), 3);
            assert_counts(&db, "after overwriting around the cursor");
            db.drop_snapshot(snapshot).unwrap().unwrap();
            assert_counts(&db, "after the second attempt");
            assert_eq!(stored_counts(&db).keys().copied().collect::<Vec<_>>(), [30, 31, 32]);
        }
    }
}

/// One idle shard keeps `checkpoint_lsn` far below what the others hold. A
/// snapshot taken before they fold again still has to keep all of its pages.
#[test]
fn a_snapshot_taken_right_after_a_restart_keeps_its_pages() {
    let (f, db) = Fixture::new(false, 64);
    let vol = db.create_volume().unwrap();
    let mappings: Vec<(Lba, Pba)> = (0..100).map(|i| (i * 7, i)).collect();
    write(&db, vol, &mappings, 1);
    db.flush().unwrap();
    drop(db);
    let db = f.reopen();
    let snapshot = db.take_snapshot(vol).unwrap();
    for tag in 2..5 {
        write(&db, vol, &mappings, tag);
        db.flush().unwrap();
    }
    drop(db);
    let db = f.reopen();
    let view = db.snapshot_view(snapshot).unwrap();
    let kept: Vec<_> = view.range(..).unwrap().map(|r| r.unwrap()).collect();
    assert_eq!(kept.len(), mappings.len());
    drop(view);
    assert_counts(&db, "with the snapshot");
}

/// More changes than one transaction takes, in several chunks.
#[test]
fn a_large_restore_brings_every_mapping_back() {
    let (_f, db) = Fixture::new(false, 64);
    let vol = db.create_volume().unwrap();
    let lbas: Vec<Lba> = (0..3).flat_map(|chunk| (0..9000).map(move |i| chunk * CHUNK + i)).collect();
    let block = |lba: Lba| lba % BLOCKS;
    for batch in lbas.chunks(2000) {
        let mappings: Vec<_> = batch.iter().map(|&lba| (lba, block(lba))).collect();
        write(&db, vol, &mappings, 1);
    }
    let snapshot = db.take_snapshot(vol).unwrap();
    db.range_delete(vol, 0, CHUNK + 4000).unwrap();
    let written: Vec<_> = (5000..CHUNK / 8).step_by(3).map(|lba| (lba, 7)).collect();
    write(&db, vol, &written, 2);
    write(&db, vol, &lbas[20_000..].iter().map(|&lba| (lba, 8)).collect::<Vec<_>>(), 3);

    db.restore_volume_to_snapshot(snapshot).unwrap();
    let restored: Vec<(Lba, Pba)> = db
        .range_current(vol, ..)
        .unwrap()
        .map(|r| r.map(|(lba, value)| (lba, value.head_pba())).unwrap())
        .collect();
    assert_eq!(restored, lbas.iter().map(|&lba| (lba, block(lba))).collect::<Vec<_>>());
    assert_counts(&db, "after the restore");
}

/// Random operations on a few volumes, snapshots and clones, against a model of
/// what each of them maps.
/// A restore of one volume while another one is written: that one reads what it wrote, and
/// its counts stay right.
#[test]
fn a_restore_leaves_the_other_volumes_alone() {
    let (_f, db) = Fixture::new(true, 256);
    db.set_rc_freed_sink(Arc::new(|_| {}));
    let [restored, written] = [(); 2].map(|()| db.create_volume().unwrap());
    write(&db, restored, &[(0, 1), (700, 2)], 1);
    let snapshot = db.take_snapshot(restored).unwrap();
    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            let mut rng = StdRng::seed_from_u64(5);
            let mut has = BTreeMap::new();
            let mut tag = 0;
            while !stop.load(Ordering::Relaxed) {
                tag += 1;
                let new: Vec<(Lba, Pba)> =
                    (0..30).map(|_| (random_lba(&mut rng), rng.gen_range(3..BLOCKS))).collect();
                write(&db, written, &new, tag);
                has.extend(new);
                for (&lba, &pba) in &has {
                    let read = db.get(written, lba).unwrap().map(|value| value.head_pba());
                    assert_eq!(read, Some(pba), "LBA {lba} after {tag} commits");
                }
            }
        });
        let end = Instant::now() + Duration::from_secs(3);
        let mut restores = 0;
        while Instant::now() < end {
            restores += 1;
            write(&db, restored, &[(0, 2), (700, restores % 3), (1400, 1)], restores as u32);
            db.restore_volume_to_snapshot(snapshot).unwrap();
            assert_eq!(db.get(restored, 0).unwrap().unwrap().head_pba(), 1);
            assert_eq!(db.get(restored, 1400).unwrap(), None);
        }
        stop.store(true, Ordering::Relaxed);
        assert!(restores > 5, "{restores}");
    });
    db.flush().unwrap();
    assert_counts(&db, "at the end");
}

fn random_operations(seed: u64, threads: bool) {
    let mut rng = StdRng::seed_from_u64(seed);
    let (f, mut db) = Fixture::new(threads, 64);
    let restored_over = Arc::new(Mutex::new(BTreeSet::new()));
    let sink: RcFreedSink = {
        let restored_over = restored_over.clone();
        Arc::new(move |batch| restored_over.lock().extend(batch.into_iter().map(|(pba, _)| pba)))
    };
    let connect = |db: &Db| {
        db.set_rc_freed_sink(sink.clone());
        db.set_rc_async_override(Some(seed % 2 == 0));
        db.latch_rc_async_switch();
    };
    connect(&db);
    let mut volumes = BTreeMap::from([(db.create_volume().unwrap(), BTreeMap::new())]);
    let mut snapshots: BTreeMap<SnapshotId, (VolumeOrdinal, BTreeMap<Lba, Pba>)> = BTreeMap::new();
    let mut last_op = String::new();
    for step in 0..120 {
        let ords: Vec<VolumeOrdinal> = volumes.keys().copied().collect();
        let vol = ords[rng.gen_range(0..ords.len())];
        let snapshot = snapshots.keys().nth(rng.gen_range(0..snapshots.len().max(1))).copied();
        let before = stored_counts(&db);
        let mut freed = None;
        let op = rng.gen_range(0..100);
        match op {
            0..45 => {
                let mappings: Vec<(Lba, Pba)> = (0..rng.gen_range(1..60))
                    .map(|_| (random_lba(&mut rng), rng.gen_range(0..BLOCKS)))
                    .collect();
                write(&db, vol, &mappings, step);
                volumes.get_mut(&vol).unwrap().extend(mappings);
            }
            45..52 => {
                let lba = random_lba(&mut rng);
                db.delete(vol, lba).unwrap();
                volumes.get_mut(&vol).unwrap().remove(&lba);
            }
            52..62 => {
                let start = random_lba(&mut rng);
                let end = start + rng.gen_range(1..2 * CHUNK);
                let mut heads = BTreeSet::new();
                let mut report = |batch: FreedMappings| {
                    heads.extend(batch.into_iter().map(|(pba, _)| pba));
                    Ok(())
                };
                db.range_delete_with(vol, start, end, &mut report).unwrap();
                volumes.get_mut(&vol).unwrap().retain(|lba, _| !(start..end).contains(lba));
                freed = Some(heads);
            }
            62..72 if snapshots.len() < 5 => {
                let id = db.take_snapshot(vol).unwrap();
                snapshots.insert(id, (vol, volumes[&vol].clone()));
            }
            72..77 if volumes.len() < 4 => {
                let Some(id) = snapshot else { continue };
                volumes.insert(db.clone_volume(id).unwrap(), snapshots[&id].1.clone());
            }
            77..86 => {
                let Some(id) = snapshot else { continue };
                if !db.clones_of_snapshot(id).is_empty() {
                    db.drop_snapshot(id).unwrap_err();
                    continue;
                }
                let report = db.drop_snapshot(id).unwrap().unwrap();
                snapshots.remove(&id);
                freed = Some(report.freed_pbas.into_iter().collect());
            }
            86..90 => {
                let held = snapshots.values().any(|(ord, _)| *ord == vol);
                if held || volumes.len() == 1 {
                    continue;
                }
                db.range_delete(vol, 0, Lba::MAX).unwrap();
                db.drop_volume(vol).unwrap().unwrap();
                volumes.remove(&vol);
            }
            90..93 => {
                let Some(id) = snapshot else { continue };
                restored_over.lock().clear();
                db.restore_volume_to_snapshot(id).unwrap();
                // With rc-async its commits return before they report.
                db.wait_apply_idle();
                freed = Some(restored_over.lock().clone());
                let (vol, map) = snapshots[&id].clone();
                volumes.insert(vol, map);
            }
            93..97 => {
                db.flush().unwrap();
            }
            _ => {
                db.flush().unwrap();
                drop(db);
                db = f.reopen();
                connect(&db);
            }
        }
        let when = format!("seed {seed} step {step} op {op} volume {vol}, before it {last_op}");
        let after = stored_counts(&db);
        assert_eq!(after, mapped_counts(&db), "{when}");
        if let Some(freed) = freed {
            let gone = before.keys().filter(|&pba| !after.contains_key(pba)).copied();
            assert_eq!(freed, gone.collect(), "reported as freed, {when}");
        }
        for (&vol, map) in &volumes {
            let current: BTreeMap<Lba, Pba> = db
                .range_current(vol, ..)
                .unwrap()
                .map(|r| r.map(|(lba, value)| (lba, value.head_pba())).unwrap())
                .collect();
            assert_eq!(&current, map, "volume {vol}, {when}");
        }
        last_op = format!("{op} on {vol}");
    }
}

#[test]
fn counts_match_the_mappings_through_random_operations() {
    crate::par::for_each_index(16, 16, |seed| {
        random_operations(seed as u64, seed % 4 == 0);
        Ok(())
    })
    .unwrap();
}

/// Overwrites, discards, snapshots coming and going and checkpoints, all at
/// once, and crashes in the middle of it.
#[test]
fn counts_survive_crashes_under_concurrent_operations() {
    crashes_under_concurrent_operations(false);
}

/// Commits return before their refcounts are applied.
#[test]
fn counts_survive_crashes_with_refcounts_behind_the_commits() {
    crashes_under_concurrent_operations(true);
}

fn crashes_under_concurrent_operations(rc_async: bool) {
    let (f, db) = Fixture::new(true, 256);
    db.set_rc_freed_sink(Arc::new(|_| {}));
    db.set_rc_async_override(Some(rc_async));
    db.latch_rc_async_switch();
    let vol = db.create_volume().unwrap();
    let stop = AtomicBool::new(false);
    let running = || !stop.load(Ordering::Relaxed);
    std::thread::scope(|scope| {
        for writer in 0..3u64 {
            let (db, running) = (&db, &running);
            scope.spawn(move || {
                let mut rng = StdRng::seed_from_u64(writer);
                let mut tag = writer as u32;
                while running() {
                    tag += 3;
                    let mappings: Vec<(Lba, Pba)> = (0..rng.gen_range(1..40))
                        .map(|_| (random_lba(&mut rng), rng.gen_range(0..BLOCKS)))
                        .collect();
                    write(db, vol, &mappings, tag);
                    if tag % 8 == 0 {
                        let start = random_lba(&mut rng);
                        db.range_delete(vol, start, start + rng.gen_range(1..200)).unwrap();
                    }
                }
            });
        }
        scope.spawn(|| {
            while running() {
                db.flush().unwrap();
            }
        });
        scope.spawn(|| {
            let mut rng = StdRng::seed_from_u64(3);
            while running() {
                if db.snapshots().len() < 3 {
                    db.take_snapshot(vol).unwrap();
                } else {
                    // Only the newest can share with the head alone.
                    let dropped = db.snapshots()[rng.gen_range(1..3)].id;
                    db.drop_snapshot(dropped).unwrap().unwrap();
                }
            }
        });
        let started = Instant::now();
        let checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut half_dropped = 0;
            while started.elapsed() < Duration::from_secs(10) {
                let crashed = f.open_crashed_copy();
                assert_counts(&crashed, "after a crash");
                for snapshot in crashed.snapshots() {
                    half_dropped += usize::from(snapshot.released_below > 0);
                    crashed.drop_snapshot(snapshot.id).unwrap().unwrap();
                    assert_counts(&crashed, "after dropping a snapshot the crash left");
                }
            }
            assert!(half_dropped > 0, "no crash hit a snapshot being dropped");
        }));
        stop.store(true, Ordering::Relaxed);
        checked.unwrap();
    });
    db.flush().unwrap();
    assert_eq!(db.rc_async_stats().commits > 0, rc_async);
    assert_counts(&db, "at the end");
}

fn lost_pages(db: &Db) -> usize {
    let report = db.verify(crate::verify::VerifyOptions::default()).unwrap();
    assert!(report.is_clean(), "{:?}", report.issues);
    if !report.orphan_pages.is_empty() {
        eprintln!("lost: {:?}, which say {:?}", report.orphan_pages, report.orphan_page_types);
    }
    report.orphan_pages.len()
}

fn wipe_and_drop(db: &Db, vol: VolumeOrdinal) {
    db.range_delete(vol, 0, Lba::MAX).unwrap();
    db.drop_volume(vol).unwrap().unwrap();
}

/// The two volumes have nothing to do with each other. That one was cloned must
/// not keep pages of the other from being freed.
#[test]
fn unrelated_clones_keep_no_pages() {
    let (_f, db) = Fixture::new(true, 64);
    let [a, b] = [(); 2].map(|()| db.create_volume().unwrap());
    let mut tag = 0;
    let mut fill = |vol| {
        tag += 1;
        let mappings: Vec<(Lba, Pba)> = (0..40).map(|i| (i * 600, i)).collect();
        write(&db, vol, &mappings, tag);
        db.flush().unwrap();
    };
    fill(a);
    fill(b);
    let of_a = db.take_snapshot(a).unwrap();
    let clone_of_a = db.clone_volume(of_a).unwrap();
    // Pages younger than the one snapshot and older than the other …
    fill(a);
    fill(clone_of_a);
    let of_b = db.take_snapshot(b).unwrap();
    let clone_of_b = db.clone_volume(of_b).unwrap();
    // … which nobody has any more.
    fill(a);
    fill(clone_of_a);
    assert_eq!(lost_pages(&db), 0, "with the clones");
    wipe_and_drop(&db, clone_of_b);
    db.drop_snapshot(of_b).unwrap().unwrap();
    wipe_and_drop(&db, clone_of_a);
    db.drop_snapshot(of_a).unwrap().unwrap();
    db.flush().unwrap();
    assert_eq!(lost_pages(&db), 0, "without them");
    assert_counts(&db, "at the end");
}

/// A clone of a clone, and one of its source: each overwrites what it shares with
/// the others.
#[test]
fn clones_read_what_the_others_overwrote() {
    let (_f, db) = Fixture::new(true, 64);
    let vol = db.create_volume().unwrap();
    let mut tag = 0;
    let mut fill = |vol| {
        tag += 1;
        let mappings: Vec<(Lba, Pba)> = (0..40).map(|i| (i * 600, u64::from(tag))).collect();
        write(&db, vol, &mappings, tag);
        db.flush().unwrap();
        u64::from(tag)
    };
    let mut volumes = vec![(vol, fill(vol))];
    let mut snapshots = Vec::new();
    for parent in [0, 1, 0, 2, 3] {
        let (source, has) = volumes[parent];
        snapshots.push(db.take_snapshot(source).unwrap());
        volumes.push((db.clone_volume(*snapshots.last().unwrap()).unwrap(), has));
        volumes[parent].1 = fill(source);
    }
    let check = |db: &Db, volumes: &[(VolumeOrdinal, Pba)]| {
        for &(vol, has) in volumes {
            for i in 0..40 {
                assert_eq!(db.get(vol, i * 600).unwrap().unwrap().head_pba(), has, "volume {vol}");
            }
        }
        assert_eq!(lost_pages(db), 0);
        assert_counts(db, "all along");
    };
    check(&db, &volumes);
    for i in [5, 1, 3, 2, 4, 0] {
        volumes[i].1 = fill(volumes[i].0);
        check(&db, &volumes);
    }
    // The youngest first, as each depends on the one it was cloned from.
    while let Some(snapshot) = snapshots.pop() {
        wipe_and_drop(&db, volumes.pop().unwrap().0);
        db.drop_snapshot(snapshot).unwrap().unwrap();
        db.flush().unwrap();
        check(&db, &volumes);
    }
}

/// A volume, a clone of it, and some checkpoints of writes to both.
fn clone_with_a_page_log(db: &Db, checkpoints: u64) -> VolumeOrdinal {
    let (vol, _, clone) = volume_with_clone(db);
    for round in 0..checkpoints {
        for vol in [vol, clone] {
            let mappings: Vec<(Lba, Pba)> = (0..9).map(|i| (i * 600 + round, round)).collect();
            write(db, vol, &mappings, 3);
        }
        db.flush().unwrap();
    }
    clone
}

#[test]
fn a_crash_after_a_page_log_was_condensed_loses_no_pages() {
    let (f, db) = Fixture::new(true, 64);
    let clone = clone_with_a_page_log(&db, 4);
    // The trees hold pages in reserve, and some that no checkpoint has seen yet.
    write(&db, clone, &[(0, 1), (5_000, 2), (70_000, 3)], 4);
    db.test_run_livelist_condense(2).unwrap();
    assert_eq!(lost_pages(&f.open_crashed_copy()), 0, "not in a checkpoint yet");
    // Twice, with no checkpoint in between that frees what the first one replaced.
    db.test_run_livelist_condense(1).unwrap();
    assert_eq!(lost_pages(&f.open_crashed_copy()), 0, "condensed again");
    db.flush().unwrap();
    assert_eq!(lost_pages(&f.open_crashed_copy()), 0, "in a checkpoint");
    wipe_and_drop(&db, clone);
    assert_eq!(lost_pages(&db), 0, "without a crash");
}

/// Some background thread may still have the volume in its hands.
#[test]
fn a_crash_after_a_volume_was_dropped_loses_no_pages() {
    let (f, db) = Fixture::new(true, 64);
    let clone = clone_with_a_page_log(&db, 2);
    let held = db.volume(clone).unwrap();
    wipe_and_drop(&db, clone);
    for _ in 0..3 {
        assert_eq!(lost_pages(&f.open_crashed_copy()), 0);
        db.flush().unwrap();
    }
    drop(held);
    assert_eq!(lost_pages(&db), 0, "without a crash");
}

/// The checkpoint has looked at all trees when the clone comes, and names it in its manifest.
#[test]
fn a_clone_written_while_a_checkpoint_runs_loses_no_pages() {
    a_volume_that_comes_while_a_checkpoint_runs(|db, snapshot| {
        let clone = db.clone_volume(snapshot).unwrap();
        let mappings: Vec<(Lba, Pba)> = (0..40).map(|i| (i * 600, i)).collect();
        write(db, clone, &mappings, 3);
    });
}

/// The same for a new one, which that manifest does not name.
#[test]
fn a_volume_made_while_a_checkpoint_runs_loses_no_pages() {
    a_volume_that_comes_while_a_checkpoint_runs(|db, _| _ = db.add_volume().unwrap());
}

/// The growing dedup table has manifests of its own, which name a new volume before any
/// checkpoint does.
#[test]
fn a_manifest_between_checkpoints_keeps_the_pages_of_a_new_volume() {
    let (f, db) = Fixture::new(true, 64);
    let vol = db.create_volume().unwrap();
    db.dedup_resize_begin(f.cfg.dedup_cuckoo_buckets * 2).unwrap();
    let crashed = f.open_crashed_copy();
    assert_eq!(lost_pages(&crashed), 0);
    write(&crashed, vol, &[(0, 1)], 1);
    crashed.flush().unwrap();
    assert_eq!(lost_pages(&crashed), 0, "after a checkpoint");
}

fn a_volume_that_comes_while_a_checkpoint_runs(comes: impl Fn(&Db, SnapshotId)) {
    let (mut f, db) = Fixture::new(true, 64);
    drop(db);
    // So that a write changes the tree at once.
    f.cfg.l2p_buffer_enabled = false;
    f.cfg.rc_authoritative_reclaim = false;
    f.pages = Arc::new(crate::page_store::MemDevice::new(16_384));
    f.journal = Arc::new(crate::lifecycle_log::MemJournalDevice::new(64));
    let (cfg, faults) = (f.cfg.clone(), f.faults.clone());
    let db = Db::create_on_device_with_faults(cfg, faults, f.pages.clone(), f.journal.clone());
    let db = db.unwrap();
    let (vol, snapshot, _) = volume_with_clone(&db);
    db.flush().unwrap();
    write(&db, vol, &[(0, 20)], 2);
    std::thread::scope(|scope| {
        let publishing = db.page_store.hold_manifests();
        let checkpoint = scope.spawn(|| db.flush().unwrap());
        while db.page_store.may_publish() {
            std::thread::sleep(Duration::from_millis(1));
        }
        comes(&db, snapshot);
        drop(publishing);
        checkpoint.join().unwrap();
    });
    assert_eq!(lost_pages(&f.open_crashed_copy()), 0);
    db.flush().unwrap();
    assert_eq!(lost_pages(&f.open_crashed_copy()), 0, "after the next one");
    assert_eq!(lost_pages(&db), 0, "without a crash");
}

#[test]
fn a_crash_loses_no_pages() {
    crashes_under_snapshots_and_clones(false);
}

#[test]
fn a_crash_loses_no_pages_with_the_settings_of_onyx() {
    crashes_under_snapshots_and_clones(true);
}

fn crashes_under_snapshots_and_clones(as_onyx: bool) {
    let (mut f, db) = Fixture::new(true, 256);
    drop(db);
    f.cfg.livelist_condense_min_segments = 3;
    f.cfg.livelist_condense_idle_interval_ms = 1;
    if as_onyx {
        f.cfg.async_reclaim_enabled = true;
        f.cfg.l2p_writeback_enabled = true;
        f.cfg.rc_delta_run_persist_enabled = true;
        f.cfg.rc_checkpoint_streaming_enabled = true;
        f.cfg.l2p_checkpoint_pipeline_enabled = true;
        f.cfg.parallel_l2p_drain_enabled = true;
    }
    f.pages = Arc::new(crate::page_store::MemDevice::new(65_536));
    f.journal = Arc::new(crate::lifecycle_log::MemJournalDevice::new(256));
    let (cfg, faults) = (f.cfg.clone(), f.faults.clone());
    let db = Db::create_on_device_with_faults(cfg, faults, f.pages.clone(), f.journal.clone());
    let db = db.unwrap();
    db.set_rc_freed_sink(Arc::new(|_| {}));
    let stop = AtomicBool::new(false);
    let running = || !stop.load(Ordering::Relaxed);
    let write_some = |vol, rng: &mut StdRng| {
        let mappings: Vec<(Lba, Pba)> = (0..rng.gen_range(1..40))
            .map(|_| (rng.gen_range(0..400) * 600, rng.gen_range(0..BLOCKS)))
            .collect();
        write(&db, vol, &mappings, rng.r#gen());
    };
    // Snapshots, clones and drops of one volume, on its own thread.
    let come_and_go = |vol, rng: &mut StdRng| {
        while running() {
            let snapshot = db.take_snapshot(vol).unwrap();
            if rng.gen_bool(0.7) {
                let clone = db.clone_volume(snapshot).unwrap();
                for _ in 0..rng.gen_range(1..20) {
                    write_some(clone, rng);
                    if rng.gen_bool(0.2) {
                        db.flush().unwrap();
                    }
                }
                wipe_and_drop(&db, clone);
            }
            db.drop_snapshot(snapshot).unwrap().unwrap();
        }
    };
    std::thread::scope(|scope| {
        for seed in 0..3u64 {
            let vol = db.create_volume().unwrap();
            let (running, write_some, come_and_go, db) = (&running, &write_some, &come_and_go, &db);
            scope.spawn(move || come_and_go(vol, &mut StdRng::seed_from_u64(seed)));
            scope.spawn(move || {
                let mut rng = StdRng::seed_from_u64(100 + seed);
                // This one stays, so that its page log grows.
                let clone = db.clone_volume(db.take_snapshot(vol).unwrap()).unwrap();
                while running() {
                    write_some(vol, &mut rng);
                    write_some(clone, &mut rng);
                    if rng.gen_bool(0.1) {
                        let start = rng.gen_range(0..400) * 600;
                        db.range_delete(vol, start, start + rng.gen_range(1..2000)).unwrap();
                    }
                }
            });
        }
        scope.spawn(|| {
            while running() {
                db.flush().unwrap();
            }
        });
        let checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let started = Instant::now();
            while started.elapsed() < Duration::from_secs(4) {
                assert_eq!(lost_pages(&f.open_crashed_copy()), 0);
            }
        }));
        stop.store(true, Ordering::Relaxed);
        checked.unwrap();
    });
    db.flush().unwrap();
    assert_eq!(lost_pages(&db), 0, "at the end");
    assert_counts(&db, "at the end");
}

/// Neither waits for the commits under way, nor do they for it.
#[test]
fn discards_and_releases_need_no_exclusive_gate() {
    let (_f, db) = Fixture::new(false, 64);
    let vol = db.create_volume().unwrap();
    write(&db, vol, &[(0, 10), (1, 11), (2, 12), (3, 13)], 1);
    let snapshot = db.take_snapshot(vol).unwrap();
    write(&db, vol, &[(0, 20)], 2);
    let freed = Arc::new(Mutex::new(Vec::new()));
    {
        let _commit = (db.drop_gate.read(), db.apply_gate.read());
        let (db, freed) = (db.clone(), freed.clone());
        let (done, finished) = crossbeam_channel::bounded(1);
        std::thread::spawn(move || {
            db.range_delete(vol, 1, 3).unwrap();
            db.release_snapshot(snapshot, &mut |batch| {
                freed.lock().extend(batch.into_iter().map(|(pba, _)| pba));
                Ok(())
            })
            .unwrap();
            done.send(()).unwrap();
        });
        finished.recv_timeout(Duration::from_secs(30)).expect("waits for a gate");
    }
    freed.lock().sort_unstable();
    assert_eq!(*freed.lock(), [10, 11, 12]);
    assert_eq!(stored_counts(&db), BTreeMap::from([(13, 1), (20, 1)]));
    assert_counts(&db, "after both");
}

#[test]
fn a_snapshot_dropped_twice_at_once_is_released_once() {
    for seed in 0..20 {
        let (_f, db) = Fixture::new(false, 64);
        let vol = db.create_volume().unwrap();
        let mut rng = StdRng::seed_from_u64(seed);
        let mut mappings = || -> Vec<(Lba, Pba)> {
            (0..60).map(|_| (random_lba(&mut rng), rng.gen_range(0..BLOCKS))).collect()
        };
        write(&db, vol, &mappings(), 1);
        let snapshot = db.take_snapshot(vol).unwrap();
        write(&db, vol, &mappings(), 2);
        let start = std::sync::Barrier::new(2);
        let dropped: usize = std::thread::scope(|scope| {
            let drops = [(); 2].map(|()| {
                scope.spawn(|| {
                    start.wait();
                    usize::from(db.drop_snapshot(snapshot).unwrap().is_some())
                })
            });
            drops.into_iter().map(|drop| drop.join().unwrap()).sum()
        });
        assert_eq!(dropped, 1);
        assert_counts(&db, "after dropping it twice");
    }
}
