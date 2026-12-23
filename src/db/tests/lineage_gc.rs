//! Lineage GC end-to-end tests.
//!
//! These exercise the head_pid advance path that the background
//! `metadb-async-reclaim` worker normally drives. Tests use
//! `Db::test_run_lineage_gc_cycle()` so they can assert state without
//! racing the worker thread.

use super::{mk_db, v};
use crate::Db;
use crate::types::NULL_PAGE;

fn dead_list_anchors(db: &Db, vol_ord: u16) -> (u64, u64) {
    db.test_dead_list_anchors(vol_ord)
        .expect("test helper expects volume to exist")
}

#[test]
fn lineage_gc_noop_on_empty_chain() {
    // Fresh Db, no dead-list writes, no segments.
    let (_d, db) = mk_db();
    let advanced = db.test_run_lineage_gc_cycle().unwrap();
    assert_eq!(advanced, 0);
    let (head, tail) = dead_list_anchors(&db, 0);
    assert_eq!(head, NULL_PAGE);
    assert_eq!(tail, NULL_PAGE);
}

#[test]
fn lineage_gc_advances_head_when_rc_zero_and_no_snapshot() {
    // Write + overwrite a few LBAs so the dead-list buffer fills, then
    // flush to materialize a segment. The hot path's RC decref on
    // overwrite drives each old PBA's rc to 0 before the GC runs, so
    // every record in the head segment passes both filters.
    let (_d, db) = mk_db();
    for i in 0u64..32 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    for i in 0u64..32 {
        db.insert(0, i, v((i as u8).wrapping_add(1))).unwrap();
    }
    db.flush().unwrap();
    let (head_before, tail_before) = dead_list_anchors(&db, 0);
    assert_ne!(head_before, NULL_PAGE);
    assert_eq!(head_before, tail_before, "single-segment chain");

    // GC should advance head past the only segment, clearing both
    // anchors back to NULL_PAGE.
    let advanced = db.test_run_lineage_gc_cycle().unwrap();
    assert_eq!(advanced, 1);
    let (head_after, tail_after) = dead_list_anchors(&db, 0);
    assert_eq!(head_after, NULL_PAGE);
    assert_eq!(tail_after, NULL_PAGE);
}

#[test]
fn lineage_gc_metrics_attribute_advance_and_rc_bail() {
    // Instrumentation for Fix B: prove `gc_plan_head_advance` attributes
    // each head decision and quantifies the rc>0 whole-segment bail's
    // reclaim debt. Eight LBAs, each its own distinct PBA, written then
    // overwritten so one head segment forms holding eight dead records
    // (old PBAs 10..=17).
    let (_d, db) = mk_db();
    for i in 0u64..8 {
        db.insert(0, i, v(10 + i as u8)).unwrap();
    }
    for i in 0u64..8 {
        db.insert(0, i, v(20 + i as u8)).unwrap();
    }
    db.flush().unwrap();

    // Force one dead record (PBA 17) to rc>0 so the whole-segment bail
    // fires. The other seven are rc==0 — freeable, but stuck behind the
    // one rc>0 sibling. That stuck count is the reclaim debt Fix B targets.
    assert_eq!(db.incref_pba(17, 1).unwrap(), 1, "PBA 17 → rc==1");

    let before = db.metrics_snapshot();
    assert_eq!(
        db.test_run_lineage_gc_cycle().unwrap(),
        0,
        "rc>0 record must block head advance"
    );
    let after = db.metrics_snapshot();
    assert_eq!(
        after.lineage_gc_head_skipped_rc - before.lineage_gc_head_skipped_rc,
        1,
        "bail must be attributed to rc>0"
    );
    assert_eq!(
        after.lineage_gc_head_advanced - before.lineage_gc_head_advanced,
        0
    );
    assert_eq!(
        after.lineage_gc_head_skipped_snap - before.lineage_gc_head_skipped_snap,
        0
    );
    assert_eq!(
        after.lineage_gc_head_blocked_rc0_pbas - before.lineage_gc_head_blocked_rc0_pbas,
        7,
        "seven rc==0 records stuck behind the one rc>0 sibling"
    );

    // Release PBA 17 → rc==0; the segment now advances and the advance is
    // attributed, surfacing all eight dead PBAs.
    assert_eq!(db.decref_pba(17, 1).unwrap(), 0, "PBA 17 → rc==0");
    let before2 = db.metrics_snapshot();
    assert_eq!(
        db.test_run_lineage_gc_cycle().unwrap(),
        1,
        "rc==0 segment must advance"
    );
    let after2 = db.metrics_snapshot();
    assert_eq!(
        after2.lineage_gc_head_advanced - before2.lineage_gc_head_advanced,
        1
    );
    assert_eq!(
        after2.lineage_gc_head_dead_pbas - before2.lineage_gc_head_dead_pbas,
        8,
        "all eight dead PBAs surfaced once unblocked"
    );
}

#[test]
fn lineage_gc_defers_when_snapshot_pins_record() {
    // Sequence: write, snapshot (pins the original birth_lsn through
    // its created_lsn), overwrite (records the death). The dead
    // record's [birth, death) window overlaps the snapshot's
    // created_lsn, so the snap-pin filter blocks GC.
    let (_d, db) = mk_db();
    for i in 0u64..16 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    // Snapshot now. created_lsn > all current birth_lsns; later
    // overwrites will give the dead records death_lsn > snapshot's
    // created_lsn, putting created_lsn inside [birth, death).
    let _snap = db.take_snapshot(0).unwrap();
    for i in 0u64..16 {
        db.insert(0, i, v((i as u8).wrapping_add(1))).unwrap();
    }
    db.flush().unwrap();
    let (head_before, _) = dead_list_anchors(&db, 0);
    assert_ne!(head_before, NULL_PAGE);

    // GC should refuse to advance — the snapshot still pins the
    // PBAs in the head segment.
    let advanced = db.test_run_lineage_gc_cycle().unwrap();
    assert_eq!(advanced, 0);
    let (head_after, _) = dead_list_anchors(&db, 0);
    assert_eq!(
        head_after, head_before,
        "snapshot-pinned head must not advance"
    );
}

#[test]
fn lineage_gc_resumes_after_snapshot_drops() {
    let (_d, db) = mk_db();
    for i in 0u64..16 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    let snap = db.take_snapshot(0).unwrap();
    for i in 0u64..16 {
        db.insert(0, i, v((i as u8).wrapping_add(1))).unwrap();
    }
    db.flush().unwrap();

    // Pinned: cycle 1 doesn't advance.
    let advanced_pinned = db.test_run_lineage_gc_cycle().unwrap();
    assert_eq!(advanced_pinned, 0);

    // Drop the snapshot. The cascade decrefs the snapshot's PBAs;
    // post-drop, none of the head segment's records are pinned and
    // their rc has been forced to 0 by drop_snapshot's apply.
    db.drop_snapshot(snap).unwrap();

    // Cycle 2 should now advance head_pid to NULL_PAGE.
    let advanced_after = db.test_run_lineage_gc_cycle().unwrap();
    assert_eq!(advanced_after, 1);
    let (head_after, tail_after) = dead_list_anchors(&db, 0);
    assert_eq!(head_after, NULL_PAGE);
    assert_eq!(tail_after, NULL_PAGE);
}

#[test]
fn lineage_gc_advances_one_segment_at_a_time() {
    // Two flushes → two segments chained tail → head. The first GC
    // cycle reclaims the older (head) segment; head_pid moves to the
    // newer segment's pid, tail_pid stays put. A second cycle then
    // reclaims the remaining segment, leaving the chain empty.
    //
    // Use disjoint per-LBA value bytes across the three writes (each
    // LBA gets bytes 0x10|i, 0x20|i, 0x30|i) so no PBA is shared
    // between LBAs and every hot-path decref takes rc straight to 0.
    let (_d, db) = mk_db();
    for i in 0u64..16 {
        db.insert(0, i, v(0x10 | i as u8)).unwrap();
    }
    for i in 0u64..16 {
        db.insert(0, i, v(0x20 | i as u8)).unwrap();
    }
    db.flush().unwrap();
    let (head_after_first_flush, tail_after_first_flush) = dead_list_anchors(&db, 0);
    assert_eq!(
        head_after_first_flush, tail_after_first_flush,
        "single-segment after first flush"
    );

    for i in 0u64..16 {
        db.insert(0, i, v(0x30 | i as u8)).unwrap();
    }
    db.flush().unwrap();
    let (head_after_second_flush, tail_after_second_flush) = dead_list_anchors(&db, 0);
    assert_eq!(
        head_after_second_flush, head_after_first_flush,
        "head_pid pins to oldest segment"
    );
    assert_ne!(
        tail_after_second_flush, head_after_second_flush,
        "tail moved forward to newer segment"
    );

    // Cycle 1: reclaim the old head; head_pid jumps to the second
    // segment's pid, tail_pid unchanged.
    let advanced_first = db.test_run_lineage_gc_cycle().unwrap();
    assert_eq!(advanced_first, 1);
    let (head_mid, tail_mid) = dead_list_anchors(&db, 0);
    assert_eq!(head_mid, tail_after_second_flush);
    assert_eq!(tail_mid, tail_after_second_flush);
    // The new head still names the segment that is gone.
    let report = db.verify(Default::default()).unwrap();
    assert!(report.is_clean(), "{:?}", report.issues);

    // Cycle 2: reclaim the now-only segment.
    let advanced_second = db.test_run_lineage_gc_cycle().unwrap();
    assert_eq!(advanced_second, 1);
    let (head_end, tail_end) = dead_list_anchors(&db, 0);
    assert_eq!(head_end, NULL_PAGE);
    assert_eq!(tail_end, NULL_PAGE);
}

#[test]
fn lineage_gc_idempotent_when_chain_already_empty() {
    let (_d, db) = mk_db();
    for i in 0u64..16 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    for i in 0u64..16 {
        db.insert(0, i, v((i as u8).wrapping_add(1))).unwrap();
    }
    db.flush().unwrap();
    // First cycle advances + clears.
    assert_eq!(db.test_run_lineage_gc_cycle().unwrap(), 1);
    // Subsequent cycles are no-ops.
    assert_eq!(db.test_run_lineage_gc_cycle().unwrap(), 0);
    assert_eq!(db.test_run_lineage_gc_cycle().unwrap(), 0);
}

#[test]
fn lineage_gc_advance_survives_reopen() {
    use tempfile::TempDir;
    let dir = TempDir::new().unwrap();
    {
        let db = Db::create(dir.path()).unwrap();
        for i in 0u64..16 {
            db.insert(0, i, v(i as u8)).unwrap();
        }
        for i in 0u64..16 {
            db.insert(0, i, v((i as u8).wrapping_add(1))).unwrap();
        }
        db.flush().unwrap();
        let (head_before, _) = db.test_dead_list_anchors(0).unwrap();
        assert_ne!(head_before, NULL_PAGE);
        assert_eq!(db.test_run_lineage_gc_cycle().unwrap(), 1);
        let (head_after, tail_after) = db.test_dead_list_anchors(0).unwrap();
        assert_eq!(head_after, NULL_PAGE);
        assert_eq!(tail_after, NULL_PAGE);
        // GC's manifest commit must be durable — but the GC pass
        // ran AFTER flush, so the chain anchors landed in the
        // current manifest slot. Drop forces the wait for any
        // pending background work.
    }
    let db = Db::open(dir.path()).unwrap();
    let (head_reopen, tail_reopen) = db.test_dead_list_anchors(0).unwrap();
    // Either NULL_PAGE (GC committed) or the original chain (GC
    // didn't commit). plumbing-only: we asserted GC ran
    // pre-close so the manifest must reflect that.
    assert_eq!(head_reopen, NULL_PAGE);
    assert_eq!(tail_reopen, NULL_PAGE);
}

// ── cross-volume snap_pin via descendant.branched_at_lsn ──

// A clone's `branched_at_lsn` must pin parent dead-list records whose
// `[birth, death)` window contains it — otherwise the parent's GC
// would free a PBA the clone still observes through its COW-shared
// L2P (the background promotion walker has not yet run, so the global
// rc hasn't been bumped for the clone's lineage).
#[test]
fn lineage_gc_pins_parent_pba_via_descendant_branched_lsn() {
    use super::BOOTSTRAP_VOLUME_ORD;

    let (_d, db) = mk_db();
    // Write a batch of LBAs on the parent. These birth_lsns will be
    // bracketed by the snapshot we take next.
    for i in 0u64..16 {
        db.insert(BOOTSTRAP_VOLUME_ORD, i, v(i as u8)).unwrap();
    }
    // Snapshot + clone establish the lineage. The clone's
    // `branched_at_lsn` equals the snapshot's `created_lsn`, which
    // sits strictly above every prior birth_lsn.
    let snap = db.take_snapshot(BOOTSTRAP_VOLUME_ORD).unwrap();
    let _clone = db.clone_volume(snap).unwrap();
    // Drop the snapshot — without 's descendant pin, the
    // parent's GC would now happily free the PBAs that the clone
    // still references via the COW L2P. must hold them
    // because `clone.parent_vol_ord == Some(parent)` and the
    // clone's `branched_at_lsn ∈ [birth, death)` for every record
    // about to be emitted by the parent's overwrites.
    db.drop_snapshot(snap).unwrap();

    // Now overwrite the parent's LBAs — each L2pRemap emits a dead
    // record into the bootstrap volume's chain with `death_lsn`
    // strictly above the snapshot's `created_lsn` (= clone's
    // branched_at_lsn).
    for i in 0u64..16 {
        db.insert(BOOTSTRAP_VOLUME_ORD, i, v((i as u8).wrapping_add(1)))
            .unwrap();
    }
    db.flush().unwrap();
    let (head_before, _) = dead_list_anchors(&db, BOOTSTRAP_VOLUME_ORD);
    assert_ne!(head_before, NULL_PAGE);

    let advanced = db.test_run_lineage_gc_cycle().unwrap();
    assert_eq!(
        advanced, 0,
        "cross-volume snap_pin (descendant.branched_at_lsn) must \
         block the parent's GC even though no snapshot is left"
    );
    let (head_after, _) = dead_list_anchors(&db, BOOTSTRAP_VOLUME_ORD);
    assert_eq!(head_after, head_before, "head_pid must not advance");
}

// ── GC always emits commit_free_pbas ──

fn mk_db_with_emit_freepbas() -> (tempfile::TempDir, std::sync::Arc<Db>) {
    use crate::Config;
    let dir = tempfile::TempDir::new().unwrap();
    let cfg = Config::new(dir.path());
    let db = Db::create_with_config(cfg).unwrap();
    (dir, db)
}

// GC emits a `commit_free_pbas` for each advancing volume.
// We can't observe the outcome directly (the driver discards it), so
// the contract test is "the cycle advanced AND the LSN advanced past
// the writes' last LSN", which is only possible if GC committed at least
// one record.
#[test]
fn gc_emits_freepbas() {
    let (_d, db) = mk_db_with_emit_freepbas();
    for i in 0u64..32 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    for i in 0u64..32 {
        db.insert(0, i, v((i as u8).wrapping_add(1))).unwrap();
    }
    db.flush().unwrap();

    let lsn_before_gc = db.last_applied_lsn();
    let (head_before, _) = dead_list_anchors(&db, 0);
    assert_ne!(head_before, NULL_PAGE, "writes should have built a segment");

    let advanced = db.test_run_lineage_gc_cycle().unwrap();
    assert_eq!(advanced, 1);

    // Chain truncated and the commit_free_pbas advanced last_applied_lsn.
    let (head_after, tail_after) = dead_list_anchors(&db, 0);
    assert_eq!(head_after, NULL_PAGE);
    assert_eq!(tail_after, NULL_PAGE);
    let lsn_after_gc = db.last_applied_lsn();
    assert!(
        lsn_after_gc > lsn_before_gc,
        "lineage GC must call commit_free_pbas (lsn {lsn_before_gc} -> {lsn_after_gc})"
    );
}

#[test]
fn lineage_gc_emit_freepbas_false_is_rejected() {
    use crate::Config;
    let dir = tempfile::TempDir::new().unwrap();
    let mut cfg = Config::new(dir.path());
    cfg.lineage_gc_emit_freepbas = false;

    let err = match Db::create_with_config(cfg) {
        Ok(_) => panic!("lineage_gc_emit_freepbas=false should be rejected"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("lineage_gc_emit_freepbas=false"),
        "unexpected error: {err}"
    );
}

// a registered `freed_pbas_sink` receives the
// `ApplyOutcome::FreePbas.freed_pbas` set produced by the GC cycle's
// internal `commit_free_pbas` apply. Verifies the sink fires exactly
// once with a non-empty list and is keyed by the GC'd volume ordinal.
#[test]
fn freed_pbas_sink_receives_lineage_gc_outcomes() {
    use std::sync::Arc;
    use std::sync::Mutex;

    let (_d, db) = mk_db_with_emit_freepbas();
    for i in 0u64..16 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    for i in 0u64..16 {
        db.insert(0, i, v((i as u8).wrapping_add(1))).unwrap();
    }
    db.flush().unwrap();

    let captured: Arc<Mutex<Vec<(crate::types::VolumeOrdinal, Vec<crate::types::Pba>)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let captured_clone = captured.clone();
    db.set_freed_pbas_sink(Arc::new(move |vol_ord, pbas| {
        captured_clone.lock().unwrap().push((vol_ord, pbas));
    }));

    let advanced = db.test_run_lineage_gc_cycle().unwrap();
    assert_eq!(advanced, 1);

    let captured = captured.lock().unwrap();
    assert_eq!(
        captured.len(),
        1,
        "sink should fire exactly once per advancing volume, got {captured:?}"
    );
    let (vol_ord, pbas) = &captured[0];
    assert_eq!(*vol_ord, 0);
    assert!(!pbas.is_empty(), "GC cycle freed nothing: {pbas:?}");
}

// Once the clone's `parent_vol_ord` is cleared (the promotion walker background
// promotion walker's last act after PromotionComplete), the parent's
// GC must resume — the descendant no longer counts as a pin point.
#[test]
fn lineage_gc_resumes_after_promotion_clears_parent_vol_ord() {
    use super::BOOTSTRAP_VOLUME_ORD;

    let (_d, db) = mk_db();
    for i in 0u64..16 {
        db.insert(BOOTSTRAP_VOLUME_ORD, i, v(i as u8)).unwrap();
    }
    let snap = db.take_snapshot(BOOTSTRAP_VOLUME_ORD).unwrap();
    let clone = db.clone_volume(snap).unwrap();
    db.drop_snapshot(snap).unwrap();
    for i in 0u64..16 {
        db.insert(BOOTSTRAP_VOLUME_ORD, i, v((i as u8).wrapping_add(1)))
            .unwrap();
    }
    db.flush().unwrap();

    // First cycle: descendant pin still active, parent GC blocked.
    assert_eq!(db.test_run_lineage_gc_cycle().unwrap(), 0);

    // Simulate the background promotion walker finishing: clear the
    // descendant's parent edge. wires this through a real
    // `LifecycleOp::PromotionComplete` apply; for lineage pinning the test helper
    // mutates manifest + in-memory state directly.
    db.test_clear_parent_vol_ord(clone);

    // Second cycle: parent now has no pinning descendant, so head
    // advance is unblocked.
    let advanced = db.test_run_lineage_gc_cycle().unwrap();
    assert_eq!(advanced, 1);
    let (head_after, tail_after) = dead_list_anchors(&db, BOOTSTRAP_VOLUME_ORD);
    assert_eq!(head_after, NULL_PAGE);
    assert_eq!(tail_after, NULL_PAGE);
}

// ── The production trigger: the background LineageGcWorker drives the
//    FreePbas-emitting GC on its own, with NO manual cycle call. This is
//    the regression test for the "lineage GC has no production
//    trigger" bug — on the pre-fix code the head never advances and the
//    sink never fires, so the poll below times out. ──
#[test]
fn background_lineage_gc_worker_drains_without_manual_cycle() {
    use crate::Config;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    let dir = tempfile::TempDir::new().unwrap();
    let mut cfg = Config::new(dir.path());
    cfg.lineage_gc_enabled = true; // off by default for standalone metadb
    cfg.lineage_gc_interval_ms = 10; // poll fast so the test is quick
    cfg.lineage_gc_max_cycles_per_wake = 16;
    let db = Db::create_with_config(cfg).unwrap();

    // Capture FreePbas the worker surfaces.
    let captured: Arc<Mutex<Vec<crate::types::Pba>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = captured.clone();
    db.set_freed_pbas_sink(Arc::new(move |_vol_ord, pbas| {
        captured_clone.lock().unwrap().extend(pbas);
    }));

    // Build a single dead-list segment (write + overwrite + flush). No
    // snapshot, so every record is rc==0 and unpinned → fully reclaimable.
    for i in 0u64..32 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    for i in 0u64..32 {
        db.insert(0, i, v((i as u8).wrapping_add(1))).unwrap();
    }
    db.flush().unwrap();
    let (head_before, _) = dead_list_anchors(&db, 0);
    assert_ne!(head_before, NULL_PAGE, "writes should have built a segment");

    // Wait for the BACKGROUND worker to advance the chain. No
    // `test_run_lineage_gc_cycle()` call — the worker must do it.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (head, _) = dead_list_anchors(&db, 0);
        if head == NULL_PAGE {
            break;
        }
        if Instant::now() >= deadline {
            panic!(
                "background lineage GC worker did not advance head within 10s \
                 (head still {head}); the production trigger is not firing"
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    let (head_after, tail_after) = dead_list_anchors(&db, 0);
    assert_eq!(head_after, NULL_PAGE);
    assert_eq!(tail_after, NULL_PAGE);
    assert!(
        !captured.lock().unwrap().is_empty(),
        "worker advanced the chain but surfaced no FreePbas to the sink"
    );
}

// ── Fix B: guarded Option 3 (`lineage_gc_drop_dedup_shared`) ──

fn mk_db_with_drop_dedup_shared() -> (tempfile::TempDir, std::sync::Arc<Db>) {
    use crate::Config;
    let dir = tempfile::TempDir::new().unwrap();
    let mut cfg = Config::new(dir.path());
    cfg.lineage_gc_drop_dedup_shared = true;
    let db = Db::create_with_config(cfg).unwrap();
    (dir, db)
}

// With `lineage_gc_drop_dedup_shared`, a head segment mixing rc==0
// (exclusive) and rc>0 (dedup-membership) records ADVANCES — surfacing only
// the rc==0 PBAs and DROPPING the rc>0 ones (no surface, no decref) — instead
// of the whole-segment bail that stranded the rc==0 siblings (the reclaim-lag
// bug). The dropped PBA's reclaim is owned by the client's dedup
// orphan-reclaim path, so its rc must be left untouched.
#[test]
fn drop_dedup_shared_advances_surfacing_rc0_and_dropping_shared() {
    use std::sync::{Arc, Mutex};
    let (_d, db) = mk_db_with_drop_dedup_shared();
    // 8 LBAs, distinct old PBAs 10..=17.
    for i in 0u64..8 {
        db.insert(0, i, v(10 + i as u8)).unwrap();
    }
    for i in 0u64..8 {
        db.insert(0, i, v(20 + i as u8)).unwrap();
    }
    db.flush().unwrap();

    // Force the last dead record (PBA 17) to rc>0 — a dedup-membership PBA.
    assert_eq!(db.incref_pba(17, 1).unwrap(), 1, "PBA 17 -> rc==1");

    // Capture surfaced FreePbas.
    let captured: Arc<Mutex<Vec<crate::types::Pba>>> = Arc::new(Mutex::new(Vec::new()));
    let cc = captured.clone();
    db.set_freed_pbas_sink(Arc::new(move |_v, pbas| cc.lock().unwrap().extend(pbas)));

    let before = db.metrics_snapshot();
    assert_eq!(
        db.test_run_lineage_gc_cycle().unwrap(),
        1,
        "drop mode must advance past the rc>0 record, not bail"
    );
    let after = db.metrics_snapshot();

    // Chain fully advanced (the whole segment, including the dropped record).
    let (head, tail) = dead_list_anchors(&db, 0);
    assert_eq!(head, NULL_PAGE);
    assert_eq!(tail, NULL_PAGE);

    // Exactly one rc>0 record dropped; seven rc==0 records surfaced; no
    // whole-segment rc-bail was recorded.
    assert_eq!(
        after.lineage_gc_head_dropped_dedup_shared - before.lineage_gc_head_dropped_dedup_shared,
        1
    );
    assert_eq!(
        after.lineage_gc_head_skipped_rc - before.lineage_gc_head_skipped_rc,
        0,
        "drop mode must not take the whole-segment bail path"
    );
    assert_eq!(
        after.lineage_gc_head_dead_pbas - before.lineage_gc_head_dead_pbas,
        7,
        "only the seven rc==0 PBAs surface; the rc>0 one is dropped"
    );

    // The surfaced set is exactly PBAs 10..=16 — PBA 17 was NOT surfaced.
    let mut got = captured.lock().unwrap().clone();
    got.sort_unstable();
    assert_eq!(got, (10u64..=16).collect::<Vec<crate::types::Pba>>());

    // The dropped PBA's rc was NOT decreffed by lineage (the dedup path owns
    // it): it is still rc==1, so this decref takes it to 0.
    assert_eq!(
        db.decref_pba(17, 1).unwrap(),
        0,
        "PBA 17 rc must be untouched by the drop (still 1 before this decref)"
    );
}

// Clone-safety guard: even with `lineage_gc_drop_dedup_shared` on, an ACTIVE
// descendant (clone) pin must still bail the whole volume — a
// clone-promotion-shared PBA has no dedup_index entry, so dropping its record
// would permanently leak it. The snap/descendant pin is checked BEFORE the
// rc>0 drop, so the segment is left intact while the clone references it.
#[test]
fn drop_dedup_shared_still_bails_on_active_descendant_pin() {
    use super::BOOTSTRAP_VOLUME_ORD;
    let (_d, db) = mk_db_with_drop_dedup_shared();
    for i in 0u64..16 {
        db.insert(BOOTSTRAP_VOLUME_ORD, i, v(i as u8)).unwrap();
    }
    let snap = db.take_snapshot(BOOTSTRAP_VOLUME_ORD).unwrap();
    let _clone = db.clone_volume(snap).unwrap();
    db.drop_snapshot(snap).unwrap();
    for i in 0u64..16 {
        db.insert(BOOTSTRAP_VOLUME_ORD, i, v((i as u8).wrapping_add(1)))
            .unwrap();
    }
    db.flush().unwrap();
    let (head_before, _) = dead_list_anchors(&db, BOOTSTRAP_VOLUME_ORD);
    assert_ne!(head_before, NULL_PAGE);

    let before = db.metrics_snapshot();
    let advanced = db.test_run_lineage_gc_cycle().unwrap();
    let after = db.metrics_snapshot();
    assert_eq!(
        advanced, 0,
        "active descendant pin must bail even in drop mode (clone-shared PBA \
         has no dedup entry; dropping it would leak)"
    );
    assert_eq!(
        after.lineage_gc_head_dropped_dedup_shared - before.lineage_gc_head_dropped_dedup_shared,
        0,
        "nothing may be dropped while a descendant pins the segment"
    );
    let (head_after, _) = dead_list_anchors(&db, BOOTSTRAP_VOLUME_ORD);
    assert_eq!(
        head_after, head_before,
        "head must not advance under the pin"
    );
}
