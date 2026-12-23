//! A lifecycle op must not deadlock with the L2P prefold worker.
//!
//! `take_snapshot`, `drop_snapshot`, `create_volume` and `drop_volume` hold
//! `drop_gate.write()` while they wait for a forced sync. If another cycle is
//! still running, that cycle asks the prefold worker to fold the op's own
//! (Quiescing) BFG and waits for the answer before it completes. A worker that
//! waits for `drop_gate.read()` therefore closes a ring: op -> sync cycle ->
//! prefold worker -> op. The worker must skip the fold instead.
//!
//! The window is pinned, not raced: the test keeps the op from taking
//! `drop_gate` until the other cycle runs, and holds the dedup checkpoint lock,
//! which that cycle takes before it requests the prefold, until the op has
//! rolled its BFG to Quiescing.
//!
//! A regression hangs, so every wait has a deadline that panics.

use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use super::v;
use crate::Db;

const DEADLINE: Duration = Duration::from_secs(10);

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < DEADLINE, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Run `op` while a sync cycle is in flight and the op's own BFG is its
/// Quiescing successor. `setup` builds what the op needs.
fn lifecycle_op_finishes_during_a_running_cycle<S: Send + 'static>(
    what: &str,
    setup: impl FnOnce(&Db) -> S,
    op: impl FnOnce(&Db, S) + Send + 'static,
) {
    let dir = tempfile::TempDir::new().unwrap();
    let mut cfg = crate::config::Config::new(dir.path());
    cfg.shards_per_partition = 1;
    cfg.bfg_threads_enabled = true;
    cfg.l2p_checkpoint_pipeline_enabled = true;
    // Only the forced syncs below may roll a BFG.
    cfg.bfg_timeout_ms = 600_000;
    let db = Db::create_with_config(cfg).unwrap();
    let vol = db.create_volume().unwrap();
    db.insert(vol, 1, v(1)).unwrap();
    let state = setup(&db);
    db.insert(vol, 2, v(2)).unwrap();

    // Sync cycles run without `drop_gate`, so a drop gets through its planning.
    let gate = db.drop_gate.read();
    let op = {
        let db = Arc::clone(&db);
        thread::spawn(move || op(&db, state))
    };
    wait_for("the op to wait for drop_gate", || {
        db.drop_gate.try_read().is_none()
    });
    let before = db.metrics_snapshot();

    let cycle_pin = db.dedup_index.ckpt_lock();
    let running = db.bfg.open_bfg();
    let flush = {
        let db = Arc::clone(&db);
        thread::spawn(move || db.flush().map(|_| ()))
    };
    wait_for("the first cycle to start", || {
        db.bfg.snapshot().syncing_bfg == Some(running)
    });
    drop(gate);
    wait_for("the op to roll its own BFG", || {
        db.bfg.snapshot().quiescing_bfg == Some(running + 1)
    });
    assert!(
        db.drop_gate.try_read().is_none(),
        "{what} must hold drop_gate while it waits for the sync"
    );
    drop(cycle_pin);

    wait_for(&format!("{what} (prefold deadlock)"), || op.is_finished());
    op.join().unwrap();
    wait_for("the first flush", || flush.is_finished());
    flush.join().unwrap().unwrap();

    // The op met the prefold worker, and the worker stood aside.
    let after = db.metrics_snapshot();
    assert_eq!(after.l2p_prefold_attempts, before.l2p_prefold_attempts + 1);
    assert_eq!(after.l2p_prefold_skipped, before.l2p_prefold_skipped + 1);
    assert_eq!(db.get(vol, 1).unwrap(), Some(v(1)));
    assert_eq!(db.get(vol, 2).unwrap(), Some(v(2)));
}

#[test]
fn take_snapshot_does_not_deadlock_with_prefold() {
    lifecycle_op_finishes_during_a_running_cycle(
        "take_snapshot",
        |_| (),
        |db, ()| {
            db.take_snapshot(0).unwrap();
        },
    );
}

#[test]
fn drop_snapshot_does_not_deadlock_with_prefold() {
    lifecycle_op_finishes_during_a_running_cycle(
        "drop_snapshot",
        |db| db.take_snapshot(0).unwrap(),
        |db, snap| {
            assert!(db.drop_snapshot(snap).unwrap().is_some());
        },
    );
}

#[test]
fn create_volume_does_not_deadlock_with_prefold() {
    lifecycle_op_finishes_during_a_running_cycle(
        "create_volume",
        |_| (),
        |db, ()| {
            db.create_volume().unwrap();
        },
    );
}

#[test]
fn drop_volume_does_not_deadlock_with_prefold() {
    lifecycle_op_finishes_during_a_running_cycle(
        "drop_volume",
        |db| db.create_volume().unwrap(),
        |db, victim| {
            assert!(db.drop_volume(victim).unwrap().is_some());
        },
    );
}
