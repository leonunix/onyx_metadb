//! rc-async: a commit without dedup ops returns before its refcount stages;
//! the stages keep their RC-lane order, the BFG slot and the apply gate, and
//! report freed PBAs through the rc-freed sink.

use super::*;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

type Freed = Arc<parking_lot::Mutex<Vec<(Pba, L2pValue)>>>;

fn rc_async_cfg(dir: &std::path::Path) -> crate::config::Config {
    let mut cfg = crate::config::Config::new(dir);
    cfg.l2p_buffer_enabled = true;
    cfg.commit_direct_apply_enabled = false;
    cfg.rc_authoritative_reclaim = true;
    cfg
}

fn install_sink(db: &Db) -> Freed {
    let freed: Freed = Arc::default();
    let sink = freed.clone();
    db.set_rc_freed_sink(Arc::new(move |items| sink.lock().extend(items)));
    freed
}

fn mk_rc_async_db(on: bool) -> (tempfile::TempDir, Arc<Db>, Freed) {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Db::create_with_config(rc_async_cfg(dir.path())).unwrap();
    db.set_rc_async_override(Some(on));
    let freed = install_sink(&db);
    (dir, db, freed)
}

fn remap(lba: Lba, pba: Pba) -> WalOp {
    WalOp::L2pRemap {
        vol_ord: BOOTSTRAP_VOLUME_ORD,
        lba,
        new_value: l2p_value_with_pba(pba),
        guard: None,
    }
}

/// Park `sid`'s RC lane worker on a maintenance task until the returned
/// sender fires (or drops).
fn block_rc_lane(db: &Db, sid: usize) -> crossbeam_channel::Sender<()> {
    let (started_tx, started_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded::<()>(1);
    db.refcount_shards[sid]
        .apply_lane
        .enqueue_maintenance(Box::new(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        }));
    started_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("RC lane blocker did not start");
    release_tx
}

fn stage_with_timeout(db: &Arc<Db>, ops: Vec<WalOp>) -> Result<(Lsn, Vec<ApplyOutcome>)> {
    let (tx, rx) = crossbeam_channel::bounded(1);
    let db = Arc::clone(db);
    std::thread::spawn(move || {
        let _ = tx.send(db.stage_ops(&ops));
    });
    rx.recv_timeout(Duration::from_secs(5))
        .expect("rc-async commit did not return while its RC lane was blocked")
}

fn assert_still_blocked<T>(handle: &std::thread::JoinHandle<T>, what: &str) {
    std::thread::sleep(Duration::from_millis(150));
    assert!(
        !handle.is_finished(),
        "{what} finished while an rc-async stage was outstanding"
    );
}

#[test]
fn rc_async_commit_returns_before_its_rc_stage_and_reports_freed_through_sink() {
    let (_dir, db, freed) = mk_rc_async_db(true);
    let (lba, old_pba, new_pba) = (7_000, 0x51_000, 0x52_000);
    db.stage_ops(&[remap(lba, old_pba)]).unwrap();
    assert_eq!(db.get_refcount(old_pba).unwrap(), 1);

    let release = block_rc_lane(&db, db.refcount_shard_for(old_pba));
    let (_, outcomes) = stage_with_timeout(&db, vec![remap(lba, new_pba)]).unwrap();
    match &outcomes[..] {
        [ApplyOutcome::L2pRemap {
            applied: true,
            prev: Some(prev),
            freed_pba: None,
        }] => assert_eq!(*prev, l2p_value_with_pba(old_pba)),
        other => panic!("unexpected outcome {other:?}"),
    }
    assert_eq!(
        db.get(BOOTSTRAP_VOLUME_ORD, lba).unwrap(),
        Some(l2p_value_with_pba(new_pba)),
        "L2P is applied when the commit returns"
    );
    assert_eq!(db.rc_async_stats().outstanding, 1);
    assert!(freed.lock().is_empty());

    // A refcount reader sees every commit that returned before it.
    let reader_db = Arc::clone(&db);
    let reader = std::thread::spawn(move || reader_db.get_refcount(old_pba));
    assert_still_blocked(&reader, "get_refcount");
    release.send(()).unwrap();
    assert_eq!(reader.join().unwrap().unwrap(), 0);
    assert_eq!(db.get_refcount(new_pba).unwrap(), 1);
    assert_eq!(
        freed.lock().as_slice(),
        &[(old_pba, l2p_value_with_pba(old_pba))]
    );
    let stats = db.rc_async_stats();
    assert_eq!(stats.outstanding, 0);
    assert!(stats.commits >= 2);
    assert_eq!(stats.freed_pbas, 1);
    assert!(stats.waits >= 1);
    assert_eq!(stats.failures, 0);
}

#[test]
fn rc_async_flush_and_out_of_lane_stagers_wait_for_outstanding_stages() {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Db::create_with_config(rc_async_cfg(dir.path())).unwrap();
    db.set_rc_async_override(Some(true));
    let freed = install_sink(&db);
    let (lba, old_pba, new_pba) = (8_000, 0x61_000, 0x62_000);
    db.stage_ops(&[remap(lba, old_pba)]).unwrap();
    db.get_refcount(old_pba).unwrap();
    let mut other_pba = 0x63_000;
    while db.refcount_shard_for(other_pba) == db.refcount_shard_for(old_pba) {
        other_pba += 1;
    }

    let release = block_rc_lane(&db, db.refcount_shard_for(old_pba));
    stage_with_timeout(&db, vec![remap(lba, new_pba)]).unwrap();

    let flush_db = Arc::clone(&db);
    let flush = std::thread::spawn(move || flush_db.flush());
    // A lifecycle refcount op on a different shard still waits: it stages
    // outside the RC lanes and must not run ahead of a lower LSN.
    let incref_db = Arc::clone(&db);
    let incref = std::thread::spawn(move || incref_db.incref_pba(other_pba, 1));
    assert_still_blocked(&flush, "flush");
    assert_still_blocked(&incref, "incref_pba");
    release.send(()).unwrap();
    flush.join().unwrap().unwrap();
    assert_eq!(incref.join().unwrap().unwrap(), 1);
    assert_eq!(freed.lock().len(), 1);
    db.flush().unwrap();
    drop(db);

    let db = Db::open_with_config(rc_async_cfg(dir.path())).unwrap();
    assert_eq!(db.get_refcount(old_pba).unwrap(), 0);
    assert_eq!(db.get_refcount(new_pba).unwrap(), 1);
    assert_eq!(db.get_refcount(other_pba).unwrap(), 1);
}

#[test]
fn rc_async_failed_stage_poisons_the_pipeline() {
    let (_dir, db, freed) = mk_rc_async_db(true);
    let (lba, old_pba, new_pba) = (9_000, 0x71_000, 0x72_000);
    db.stage_ops(&[remap(lba, old_pba)]).unwrap();
    db.get_refcount(old_pba).unwrap();

    let release = block_rc_lane(&db, db.refcount_shard_for(old_pba));
    stage_with_timeout(&db, vec![remap(lba, new_pba)]).unwrap();
    // A lower-LSN lane failure published while this stage still waits.
    db.commit_poisoned
        .store(true, std::sync::atomic::Ordering::Release);
    release.send(()).unwrap();
    db.wait_apply_idle();

    let stats = db.rc_async_stats();
    assert!(stats.failures >= 1);
    assert!(freed.lock().is_empty());
    let err = db.get_refcount(old_pba).unwrap_err().to_string();
    assert!(err.contains("async refcount stage failed"), "{err}");
    let err = db.stage_ops(&[remap(lba + 1, 0x73_000)]).unwrap_err();
    assert!(err.to_string().contains("async refcount stage"), "{err}");
    // The returned commit's L2P is applied without its rc: no checkpoint may
    // publish past it.
    assert!(db.flush().is_err(), "checkpoint published past a failed rc stage");
}

/// Commits finish out of order: a higher rc-async commit can return while a
/// lower one is still applying, so the contiguous `last_applied_lsn` stays
/// below it. A refcount read after it returned must still wait for its stage.
#[test]
fn rc_reads_wait_for_a_returned_commit_above_the_applied_watermark() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut cfg = rc_async_cfg(dir.path());
    cfg.dedup_shards = 4;
    let db = Db::create_with_config(cfg).unwrap();
    db.set_rc_async_override(Some(true));
    install_sink(&db);
    let lower_pba = 0x91_000;
    let rc_sid = db.refcount_shard_for(lower_pba);
    let mut old_pba = lower_pba + 1;
    while db.refcount_shard_for(old_pba) != rc_sid {
        old_pba += 1;
    }
    let (lower_lba, lba) = (11_000, 12_000);
    db.stage_ops(&[remap(lba, old_pba)]).unwrap();
    assert_eq!(db.get_refcount(old_pba).unwrap(), 1);

    // The lower commit carries a dedup op, so it stays synchronous and pins
    // `rc_sid`'s RC lane until its dedup coordinator runs; park that
    // coordinator behind a blocked dedup lane.
    let dedup_lane = 0;
    let hash = hash_for_dedup_lane(dedup_lane, 4);
    let (started_tx, started_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded::<()>(1);
    db.dedup_lanes[dedup_lane as usize].enqueue_maintenance(Box::new(move || {
        let _ = started_tx.send(());
        let _ = release_rx.recv();
    }));
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let rc_lane = &db.refcount_shards[rc_sid].apply_lane;
    let baseline = rc_lane.inner.state.lock().last_enqueued_lsn;
    let lower_db = Arc::clone(&db);
    let lower = std::thread::spawn(move || {
        lower_db.stage_ops(&[
            remap(lower_lba, lower_pba),
            WalOp::DedupPut {
                hash,
                value: dedup_value_with_pba(lower_pba),
                old_pba: None,
            },
        ])
    });
    spin_until(Duration::from_secs(2), || {
        rc_lane.inner.state.lock().last_enqueued_lsn > baseline
    });

    let (higher_lsn, _) = stage_with_timeout(&db, vec![remap(lba, 0x92_000)]).unwrap();
    assert!(
        db.last_applied_lsn() < higher_lsn,
        "the lower commit must still hold the watermark"
    );
    assert!(db.rc_async_stats().outstanding >= 1);
    let reader_db = Arc::clone(&db);
    let reader = std::thread::spawn(move || reader_db.get_refcount(old_pba));
    assert_still_blocked(&reader, "get_refcount above the applied watermark");
    release_tx.send(()).unwrap();
    assert_eq!(reader.join().unwrap().unwrap(), 0);
    lower.join().unwrap().unwrap();
    assert_eq!(db.get_refcount(lower_pba).unwrap(), 2);
}

#[test]
fn rc_async_keeps_dedup_commits_and_sinkless_dbs_synchronous() {
    let (_dir, db, freed) = mk_rc_async_db(true);
    let (lba, old_pba, new_pba) = (10_000, 0x81_000, 0x82_000);
    db.stage_ops(&[remap(lba, old_pba)]).unwrap();
    db.get_refcount(old_pba).unwrap();
    let before = db.rc_async_stats();
    let (_, outcomes) = db
        .stage_ops(&[
            remap(lba, new_pba),
            WalOp::DedupPut {
                hash: hash_for(0x82),
                value: dedup_value_with_pba(new_pba),
                old_pba: None,
            },
        ])
        .unwrap();
    assert!(matches!(
        outcomes[0],
        ApplyOutcome::L2pRemap {
            freed_pba: Some(pba),
            ..
        } if pba == old_pba
    ));
    let after = db.rc_async_stats();
    assert_eq!(after.commits, before.commits);
    assert_eq!(after.sync_fallbacks, before.sync_fallbacks + 1);
    assert!(freed.lock().is_empty());
    assert_eq!(db.get_refcount(new_pba).unwrap(), 2);

    // No sink: the freed PBAs would have nowhere to go.
    let dir = tempfile::TempDir::new().unwrap();
    let sinkless = Db::create_with_config(rc_async_cfg(dir.path())).unwrap();
    sinkless.set_rc_async_override(Some(true));
    sinkless.stage_ops(&[remap(lba, old_pba)]).unwrap();
    let (_, outcomes) = sinkless.stage_ops(&[remap(lba, new_pba)]).unwrap();
    assert!(matches!(
        outcomes[0],
        ApplyOutcome::L2pRemap {
            freed_pba: Some(pba),
            ..
        } if pba == old_pba
    ));
    let stats = sinkless.rc_async_stats();
    assert_eq!(stats.commits, 0);
    assert_eq!(stats.sync_fallbacks, 2);
}

/// Concurrent overwrites, guarded remaps onto shared PBAs, multi-op commits and
/// dedup-bearing (synchronous) commits. Every PBA is installed fresh once, so
/// the exact ledger follows from the final mappings: rc = live L2P references
/// + dedup entries, and each PBA that ends at zero was reported freed exactly
/// once — through the sink or through an outcome.
fn concurrent_ledger_matches_model(async_on: bool) {
    let dir = tempfile::TempDir::new().unwrap();
    let mut cfg = rc_async_cfg(dir.path());
    cfg.dedup_shards = 4;
    let db = Db::create_with_config(cfg.clone()).unwrap();
    db.set_rc_async_override(Some(async_on));
    let sink_freed = install_sink(&db);
    let threads = 4u64;
    let rounds = 120u64;
    let lbas_per_thread = 12u64;
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                let mut mapping: HashMap<Lba, Pba> = HashMap::new();
                let mut installed: HashSet<Pba> = HashSet::new();
                let mut deduped: Vec<Pba> = Vec::new();
                let mut outcome_freed: Vec<Pba> = Vec::new();
                let mut next_pba = 0x1_000_000 * (t + 1);
                let base_lba = 50_000 + t * 1_000;
                let mut rng = 0x9e37_79b9_7f4a_7c15u64 ^ t;
                let mut step = || {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    rng
                };
                for round in 0..rounds {
                    let mut ops = Vec::new();
                    let mut intents = Vec::new();
                    let width = 1 + step() % 3;
                    let mut used = HashSet::new();
                    for _ in 0..width {
                        let lba = base_lba + step() % lbas_per_thread;
                        if !used.insert(lba) {
                            continue;
                        }
                        let source = base_lba + step() % lbas_per_thread;
                        let share = step() % 4 == 0;
                        let target = match mapping.get(&source) {
                            Some(&pba) if share && source != lba => {
                                ops.push(WalOp::L2pRemap {
                                    vol_ord: BOOTSTRAP_VOLUME_ORD,
                                    lba,
                                    new_value: l2p_value_with_pba(pba),
                                    guard: Some((pba, 1)),
                                });
                                pba
                            }
                            _ => {
                                next_pba += 1;
                                ops.push(remap(lba, next_pba));
                                next_pba
                            }
                        };
                        intents.push((lba, target));
                    }
                    let dedup_pba = if round % 7 == 3 {
                        let pba = intents[0].1;
                        ops.push(WalOp::DedupPut {
                            hash: hash_for((t << 32) | round),
                            value: dedup_value_with_pba(pba),
                            old_pba: None,
                        });
                        Some(pba)
                    } else {
                        None
                    };
                    let (_, outcomes) = db.stage_ops(&ops).unwrap();
                    for ((lba, target), outcome) in intents.iter().zip(&outcomes) {
                        match outcome {
                            ApplyOutcome::L2pRemap {
                                applied, freed_pba, ..
                            } => {
                                if *applied {
                                    mapping.insert(*lba, *target);
                                    installed.insert(*target);
                                }
                                outcome_freed.extend(freed_pba);
                            }
                            other => panic!("unexpected outcome {other:?}"),
                        }
                    }
                    if let Some(pba) = dedup_pba {
                        deduped.push(pba);
                    }
                }
                (mapping, installed, deduped, outcome_freed)
            })
        })
        .collect();

    let mut live: HashMap<Pba, u32> = HashMap::new();
    let mut installed = HashSet::new();
    let mut reported: Vec<Pba> = Vec::new();
    for handle in handles {
        let (mapping, inst, deduped, outcome_freed) = handle.join().unwrap();
        for pba in mapping.values() {
            *live.entry(*pba).or_default() += 1;
        }
        for pba in deduped {
            *live.entry(pba).or_default() += 1;
        }
        installed.extend(inst);
        reported.extend(outcome_freed);
    }
    reported.extend(sink_freed.lock().iter().map(|(pba, value)| {
        assert_eq!(*value, l2p_value_with_pba(*pba), "sink value names the freed pba");
        *pba
    }));
    let stats = db.rc_async_stats();
    if async_on {
        assert!(stats.commits > 0, "{stats:?}");
        assert!(stats.sync_fallbacks > 0, "dedup commits stay synchronous");
    } else {
        assert_eq!(stats.commits, 0);
        assert!(sink_freed.lock().is_empty());
    }

    let check = |db: &Db| {
        for pba in &installed {
            let want = live.get(pba).copied().unwrap_or(0);
            assert_eq!(db.get_refcount(*pba).unwrap(), want, "rc of {pba:#x}");
        }
    };
    check(&db);
    let mut seen = HashSet::new();
    for pba in &reported {
        assert!(seen.insert(*pba), "{pba:#x} reported freed twice");
        assert!(!live.contains_key(pba), "{pba:#x} reported freed but still live");
    }
    for pba in &installed {
        if !live.contains_key(pba) {
            assert!(seen.contains(pba), "{pba:#x} reached rc 0 unreported");
        }
    }
    db.flush().unwrap();
    drop(db);
    let db = Db::open_with_config(cfg).unwrap();
    check(&db);
    let audit = db.audit_refcounts(16).unwrap();
    assert!(audit.is_clean(), "{audit:?}");
}

#[test]
fn rc_async_concurrent_ledger_matches_model() {
    concurrent_ledger_matches_model(true);
}

#[test]
fn rc_sync_concurrent_ledger_matches_model() {
    concurrent_ledger_matches_model(false);
}
