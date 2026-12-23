//! Crash matrix for the WAL-free checkpoint: a crash at any point of a sync
//! cycle — before its page batch, between the batch and the manifest, around
//! the manifest fsync, after the publish but before the install — must reopen
//! to EXACTLY one published checkpoint: the last successful one, or the one
//! the crashed cycle was publishing. L2P, the dedup index and the refcount
//! ledger must all come from that same cut, so the ledger audit is clean.
//!
//! The workload mirrors onyx under `rc_authoritative_reclaim`: overwrites
//! remap an LBA to a fresh PBA (rc +1 new / -1 old), dedup hits remap an LBA
//! onto an existing block and promote its hash in the same commit (rc +1 for
//! the mapping, +1 for the entry), and orphan reclaim deletes entries.

use std::collections::HashMap;
use std::sync::Arc;

use onyx_metadb::paged::format::LEAF_VALUE_SIZE;
use onyx_metadb::testing::faults::{FaultAction, FaultController, FaultPoint};
use onyx_metadb::{Config, Db, DedupValue, L2pValue, Pba};
use tempfile::TempDir;

const VOL: u16 = 0;
const LBAS: u64 = 48;

fn lv(pba: Pba, tag: u8) -> L2pValue {
    let mut bytes = [0u8; LEAF_VALUE_SIZE];
    bytes[..8].copy_from_slice(&pba.to_be_bytes());
    bytes[8] = tag;
    bytes[LEAF_VALUE_SIZE - 1] = 1;
    L2pValue(bytes)
}

fn dv(pba: Pba) -> DedupValue {
    let mut b = [0u8; onyx_metadb::DEDUP_VALUE_SIZE];
    b[..8].copy_from_slice(&pba.to_be_bytes());
    DedupValue::new(b)
}

/// Content hash of a block: one hash per PBA (dedup targets a block).
fn hash_of(pba: Pba) -> [u8; 8] {
    pba.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_le_bytes()
}

#[derive(Clone, Default, PartialEq, Debug)]
struct Model {
    l2p: HashMap<u64, (Pba, u8)>,
    dedup: HashMap<[u8; 8], Pba>,
}

struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

/// `condense_k == 0`: delta-run persist off. Otherwise persist on, condensing
/// every `condense_k` cycles (1 = every checkpoint is a condense, the cycle
/// that folds the base array).
fn cfg(dir: &std::path::Path, threads: bool, condense_k: u64) -> Config {
    cfg_with(dir, threads, condense_k, false)
}

/// `outside`: condenses build their pages before taking the shard's fold lock.
fn cfg_with(dir: &std::path::Path, threads: bool, condense_k: u64, outside: bool) -> Config {
    let mut cfg = Config::new(dir);
    cfg.rc_condense_build_outside_fold = outside;
    cfg.l2p_buffer_enabled = true;
    cfg.rc_authoritative_reclaim = true;
    cfg.bfg_threads_enabled = threads || condense_k > 0;
    if condense_k > 0 {
        cfg.rc_checkpoint_streaming_enabled = true;
        cfg.rc_delta_run_persist_enabled = true;
        cfg.rc_condense_interval_cycles = condense_k;
    }
    cfg.dedup_cuckoo_buckets = 512;
    cfg
}

/// rc-async: overwrites return before their refcount stages (dedup-hit
/// commits stay synchronous). The freed PBAs the sink receives are not part of
/// the metadb state under test.
fn arm(db: Arc<Db>, rc_async: bool) -> Arc<Db> {
    if rc_async {
        db.set_rc_async_override(Some(true));
        db.set_rc_freed_sink(Arc::new(|_| {}));
    }
    db
}

/// Apply `ops` random mutations to `db` and `model`.
fn run_ops(db: &Db, model: &mut Model, rng: &mut Lcg, next_pba: &mut Pba, ops: usize) {
    for _ in 0..ops {
        let lba = rng.next() % LBAS;
        let tag = (rng.next() % 251) as u8;
        match rng.next() % 10 {
            // Dedup hit: map `lba` onto an existing block and promote it.
            0..=2 if !model.l2p.is_empty() => {
                let src = model.l2p.keys().copied().nth((rng.next() as usize) % model.l2p.len());
                let (pba, _) = model.l2p[&src.unwrap()];
                let mut tx = db.begin();
                tx.l2p_remap(VOL, lba, lv(pba, tag), None);
                tx.put_dedup(hash_of(pba), dv(pba));
                tx.commit_with_outcomes().unwrap();
                model.l2p.insert(lba, (pba, tag));
                model.dedup.insert(hash_of(pba), pba);
            }
            // Orphan reclaim: drop a dedup entry.
            3 if !model.dedup.is_empty() => {
                let hash = *model
                    .dedup
                    .keys()
                    .nth((rng.next() as usize) % model.dedup.len())
                    .unwrap();
                db.delete_dedup(hash).unwrap();
                model.dedup.remove(&hash);
            }
            // Overwrite with fresh data.
            _ => {
                let pba = *next_pba;
                *next_pba += 1;
                let mut tx = db.begin();
                tx.l2p_remap(VOL, lba, lv(pba, tag), None);
                tx.commit_with_outcomes().unwrap();
                model.l2p.insert(lba, (pba, tag));
            }
        }
    }
}

fn read_state(db: &Db) -> Model {
    let mut out = Model::default();
    let lbas: Vec<u64> = (0..LBAS).collect();
    for (lba, value) in lbas.iter().zip(db.multi_get(VOL, &lbas).unwrap()) {
        if let Some(value) = value {
            out.l2p.insert(*lba, (value.head_pba(), value.0[8]));
        }
    }
    for entry in db.iter_dedup().unwrap() {
        let (hash, value) = entry.unwrap();
        out.dedup.insert(hash, value.head_pba());
    }
    out
}

fn check_reopened(db: &Db, candidates: &[&Model], ctx: &str) {
    let got = read_state(db);
    assert!(
        candidates.iter().any(|m| **m == got),
        "{ctx}: reopened state matches no published checkpoint\n got: {got:?}\n candidates: {candidates:?}"
    );
    let audit = db.audit_refcounts(8).unwrap();
    assert!(
        audit.is_clean(),
        "{ctx}: refcount ledger out of step with L2P + dedup: {audit:?}"
    );
}

const FAULTS: &[FaultPoint] = &[
    FaultPoint::DeadListPostSegWriteBeforeManifest,
    FaultPoint::FlushPostLevelRewriteBeforeManifest,
    FaultPoint::RcDeltaRunPostSegWriteBeforeManifest,
    FaultPoint::RcCondensePostWriteBeforeManifest,
    FaultPoint::BfgSyncMidway,
    FaultPoint::ManifestFsyncBefore,
    FaultPoint::ManifestFsyncAfter,
    FaultPoint::DeadListPostManifestBeforeNextFlush,
    FaultPoint::RcDeltaRunPostManifestBeforeFree,
    FaultPoint::RcCondensePostManifestBeforeFree,
];

fn matrix(threads: bool, condense_k: u64, seed: u64, rc_async: bool) -> Vec<FaultPoint> {
    matrix_with(threads, condense_k, seed, rc_async, false, &[])
}

fn matrix_with(
    threads: bool,
    condense_k: u64,
    seed: u64,
    rc_async: bool,
    outside: bool,
    must_fire: &[FaultPoint],
) -> Vec<FaultPoint> {
    let dir = TempDir::new().unwrap();
    let mut rng = Lcg(seed);
    let mut next_pba: Pba = 1000;
    let mut faults = FaultController::new();
    let mut db = arm(
        Db::create_with_config_and_faults(cfg_with(dir.path(), threads, condense_k, outside), faults.clone())
            .unwrap(),
        rc_async,
    );
    let mut durable = Model::default();
    let mut live = Model::default();
    let mut fired: Vec<FaultPoint> = Vec::new();
    for round in 0..(FAULTS.len() * 30) {
        let missing = must_fire.iter().find(|point| !fired.contains(point));
        let point = match (round < FAULTS.len() * 6, missing) {
            (true, _) => FAULTS[round % FAULTS.len()],
            // A cycle condenses only if an earlier one since the open left a
            // segment, so keep at a point until a round goes without a crash.
            (false, Some(&point)) => point,
            (false, None) => break,
        };
        let ops = 20 + (rng.next() % 40) as usize;
        run_ops(&db, &mut live, &mut rng, &mut next_pba, ops);
        // Arm every point until it has fired once, then two rounds in three.
        let crash = !fired.contains(&point) || rng.next() % 3 != 0;
        if crash {
            faults.install(point, 1, FaultAction::Error);
        }
        match db.flush() {
            Ok(()) if !crash || !faults.fired(point) => {
                // Fault never reached (e.g. a persist-only point with persist
                // off): an ordinary checkpoint.
                faults.clear();
                durable = live.clone();
                let audit = db.audit_refcounts(8).unwrap();
                assert!(audit.is_clean(), "round {round}: live audit {audit:?}");
                continue;
            }
            Ok(()) => {
                // Fault fired after the publish on a path that does not
                // fail the flush: the checkpoint is published.
                faults.clear();
                durable = live.clone();
                continue;
            }
            Err(_) => {}
        }
        if !fired.contains(&point) {
            fired.push(point);
        }
        let ctx = format!(
            "round {round} crash at {point:?} (threads={threads}, k={condense_k}, rc_async={rc_async}, outside={outside})"
        );
        drop(db);
        faults = FaultController::new();
        db = arm(
            Db::open_with_config_and_faults(cfg_with(dir.path(), threads, condense_k, outside), faults.clone())
                .unwrap(),
            rc_async,
        );
        check_reopened(&db, &[&durable, &live], &ctx);
        let reopened = read_state(&db);
        durable = reopened.clone();
        live = reopened;
    }
    // Plain crash (drop without a flush) on top.
    run_ops(&db, &mut live, &mut rng, &mut next_pba, 30);
    if rc_async {
        let stats = db.rc_async_stats();
        assert!(stats.commits > 0 && stats.failures == 0, "{stats:?}");
    }
    drop(db);
    let db = Db::open_with_config(cfg_with(dir.path(), threads, condense_k, outside)).unwrap();
    check_reopened(&db, &[&durable], "final drop without flush");
    fired
}

fn assert_fired(fired: &[FaultPoint], want: &[FaultPoint]) {
    for point in want {
        assert!(fired.contains(point), "{point:?} never fired (fired: {fired:?})");
    }
}

const COMMON: &[FaultPoint] = &[
    FaultPoint::DeadListPostSegWriteBeforeManifest,
    FaultPoint::FlushPostLevelRewriteBeforeManifest,
    FaultPoint::BfgSyncMidway,
    FaultPoint::ManifestFsyncBefore,
    FaultPoint::ManifestFsyncAfter,
    FaultPoint::DeadListPostManifestBeforeNextFlush,
];

#[test]
fn crash_matrix_threads_off() {
    assert_fired(&matrix(false, 0, 0x1111, false), COMMON);
}

#[test]
fn crash_matrix_threads_on() {
    assert_fired(&matrix(true, 0, 0x2222, false), COMMON);
}

#[test]
fn crash_matrix_threads_off_rc_async() {
    assert_fired(&matrix(false, 0, 0x1112, true), COMMON);
}

#[test]
fn crash_matrix_threads_on_rc_async() {
    assert_fired(&matrix(true, 0, 0x2223, true), COMMON);
}

#[test]
fn crash_matrix_delta_run_appends() {
    let fired = matrix(true, 1_000, 0x3333, false);
    assert_fired(&fired, COMMON);
    assert_fired(
        &fired,
        &[
            FaultPoint::RcDeltaRunPostSegWriteBeforeManifest,
            FaultPoint::RcDeltaRunPostManifestBeforeFree,
        ],
    );
}

#[test]
fn crash_matrix_delta_run_condense_every_cycle() {
    condense_every_cycle(0x4444, false);
}

#[test]
fn crash_matrix_delta_run_condense_every_cycle_rc_async() {
    condense_every_cycle(0x4445, true);
}

#[test]
fn crash_matrix_delta_run_appends_rc_async() {
    let fired = matrix(true, 1_000, 0x3334, true);
    assert_fired(&fired, COMMON);
    assert_fired(
        &fired,
        &[
            FaultPoint::RcDeltaRunPostSegWriteBeforeManifest,
            FaultPoint::RcDeltaRunPostManifestBeforeFree,
        ],
    );
}

#[test]
fn crash_matrix_delta_run_condense_every_cycle_outside_fold() {
    condense_every_cycle_with(0x4446, false, true);
}

#[test]
fn crash_matrix_delta_run_condense_every_cycle_outside_fold_rc_async() {
    condense_every_cycle_with(0x4447, true, true);
}

fn condense_every_cycle(seed: u64, rc_async: bool) {
    condense_every_cycle_with(seed, rc_async, false);
}

fn condense_every_cycle_with(seed: u64, rc_async: bool, outside: bool) {
    let before = onyx_metadb::condense_builds_outside_fold();
    let condense = [
        FaultPoint::RcCondensePostWriteBeforeManifest,
        FaultPoint::RcCondensePostManifestBeforeFree,
    ];
    let fired = matrix_with(true, 1, seed, rc_async, outside, &condense);
    assert_eq!(onyx_metadb::condense_builds_outside_fold() > before, outside);
    assert_fired(&fired, COMMON);
    assert_fired(&fired, &condense);
}

/// After a crash at any point (or a clean drop) and a reopen — which
/// condenses the published segments — new ops must keep the ledger exact.
/// Regression: the post-replay commit used to rewrite every durable_seq down
/// to the replay floor, so the new-op LSNs resumed BELOW the generations of
/// the condensed base pages and the stage-time replay-skip silently dropped
/// their deltas.
#[test]
fn reopen_after_each_fault_keeps_the_ledger_exact() {
    reopen_after_each_fault(false, false);
}

#[test]
fn reopen_after_each_fault_keeps_the_ledger_exact_rc_async() {
    reopen_after_each_fault(true, false);
}

#[test]
fn reopen_after_each_fault_keeps_the_ledger_exact_outside_fold() {
    reopen_after_each_fault(false, true);
}

fn reopen_after_each_fault(rc_async: bool, outside: bool) {
    for (fi, &point) in FAULTS.iter().enumerate() {
        let dir = TempDir::new().unwrap();
        let mut rng = Lcg(0x5555 + fi as u64);
        let mut next_pba: Pba = 1000;
        let faults = FaultController::new();
        let db = arm(
            Db::create_with_config_and_faults(cfg_with(dir.path(), true, 1_000, outside), faults.clone()).unwrap(),
            rc_async,
        );
        let mut live = Model::default();
        run_ops(&db, &mut live, &mut rng, &mut next_pba, 40);
        db.flush().unwrap();
        run_ops(&db, &mut live, &mut rng, &mut next_pba, 40);
        faults.install(point, 1, FaultAction::Error);
        let _ = db.flush();
        drop(db);
        let db = arm(
            Db::open_with_config(cfg_with(dir.path(), true, 1_000, outside)).unwrap(),
            rc_async,
        );
        let mut live = read_state(&db);
        for step in 0..4 {
            run_ops(&db, &mut live, &mut rng, &mut next_pba, 30);
            let audit = db.audit_refcounts(4).unwrap();
            assert!(audit.is_clean(), "{point:?} step {step} pre-flush: {audit:?}");
            db.flush().unwrap();
            let audit = db.audit_refcounts(4).unwrap();
            assert!(audit.is_clean(), "{point:?} step {step} post-flush: {audit:?}");
            assert_eq!(read_state(&db), live, "{point:?} step {step}");
        }
    }
}

#[test]
fn persist_condense_live_audit_without_crashes() {
    persist_condense_live_audit(false);
}

#[test]
fn persist_condense_live_audit_without_crashes_outside_fold() {
    persist_condense_live_audit(true);
}

fn persist_condense_live_audit(outside: bool) {
    let dir = TempDir::new().unwrap();
    let mut rng = Lcg(0x4444);
    let mut next_pba: Pba = 1000;
    let before = onyx_metadb::condense_builds_outside_fold();
    let db = Db::create_with_config(cfg_with(dir.path(), true, 3, outside)).unwrap();
    let mut live = Model::default();
    for round in 0..30 {
        run_ops(&db, &mut live, &mut rng, &mut next_pba, 30);
        let pre = db.audit_refcounts(8).unwrap();
        assert!(pre.is_clean(), "round {round}: pre-flush audit {pre:?}");
        db.flush().unwrap();
        let audit = db.audit_refcounts(8).unwrap();
        assert!(audit.is_clean(), "round {round}: post-flush audit {audit:?}");
        assert_eq!(read_state(&db), live, "round {round}");
    }
    assert_eq!(onyx_metadb::condense_builds_outside_fold() > before, outside);
}
