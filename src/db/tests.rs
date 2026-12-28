use super::*;
use tempfile::TempDir;

pub(super) fn v(n: u8) -> L2pValue {
    let mut x = [0u8; crate::paged::format::LEAF_VALUE_SIZE];
    // Put `n` in the LOW byte of the BE u64 PBA (not the high byte —
    // that produced n × 2^56 spreads across distinct v() calls, which
    // is fine for v3/v4's inline u64 base_pba but trips v5's u32
    // pba_delta `compact_in_place did not free enough room` rebase
    // fallback when two values from this helper share a leaf).
    x[7] = n;
    // Pin the birth_lsn trailer to a small non-zero u64 so the apply
    // path's birth_lsn stamping (replaces 0 sentinel with apply lsn)
    // doesn't perturb the value bytes underneath round-trip assertions
    // throughout the test suite. The exact value doesn't matter — only
    // that it's non-zero so the stamp pass preserves it.
    x[crate::paged::format::LEAF_VALUE_SIZE - 1] = 1;
    L2pValue(x)
}

pub(super) fn mk_db() -> (TempDir, std::sync::Arc<Db>) {
    let dir = TempDir::new().unwrap();
    let db = Db::create(dir.path()).unwrap();
    (dir, db)
}

pub(super) fn mk_db_with_shards(shards: u32) -> (TempDir, std::sync::Arc<Db>) {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::new(dir.path());
    cfg.shards_per_partition = shards;
    let db = Db::create_with_config(cfg).unwrap();
    (dir, db)
}

pub(super) fn mk_db_with_cache_bytes(page_cache_bytes: u64) -> (TempDir, std::sync::Arc<Db>) {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::new(dir.path());
    cfg.page_cache_bytes = page_cache_bytes;
    let db = Db::create_with_config(cfg).unwrap();
    (dir, db)
}

#[test]
fn apply_lane_maintenance_bypasses_queued_wal_work() {
    let lane = ApplyLane::new(0, ApplyLaneKind::L2p, 0, Arc::new(MetaMetrics::new()));
    let order = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();

    let order_for_lsn1 = order.clone();
    lane.enqueue_ready(
        1,
        Box::new(move || {
            order_for_lsn1.lock().unwrap().push(1);
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        }),
    );
    started_rx.recv().unwrap();

    let pending = lane.enqueue_pending(2);
    let order_for_lsn2 = order.clone();
    let order_for_maintenance = order.clone();
    lane.enqueue_maintenance(Box::new(move || {
        order_for_maintenance.lock().unwrap().push(99);
    }));

    release_tx.send(()).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(10));
    pending.set(Box::new(move || {
        order_for_lsn2.lock().unwrap().push(2);
        done_tx.send(()).unwrap();
    }));
    done_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .unwrap();
    lane.wait_for_drain();
    assert_eq!(*order.lock().unwrap(), vec![1, 99, 2]);
    assert_eq!(lane.last_applied_lsn(), 2);
}

#[test]
fn apply_lane_reserved_slot_waits_for_work_and_release_before_advancing() {
    let metrics = Arc::new(MetaMetrics::new());
    let lane = ApplyLane::new(0, ApplyLaneKind::Refcount, 0, metrics.clone());
    let mut reserved = lane.enqueue_reserved(1);
    lane.enqueue_ready(2, Box::new(|| {}));

    reserved.wait_until_started();
    let (ran_tx, ran_rx) = std::sync::mpsc::channel();
    reserved.set(Box::new(move || ran_tx.send(()).unwrap()));
    ran_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .unwrap();
    assert_eq!(
        lane.last_applied_lsn(),
        0,
        "reserved slot must pin its LSN after work execution"
    );
    std::thread::sleep(std::time::Duration::from_millis(2));

    reserved.release();
    lane.wait_for_drain();
    assert_eq!(lane.last_applied_lsn(), 2);
    let snapshot = metrics.snapshot();
    assert!(snapshot.rc_apply_lane_reserved_hold_us >= 1_000);
    assert_eq!(snapshot.rc_apply_lane_reserved_hold_active, 0);
    assert_eq!(snapshot.rc_apply_lane_reserved_hold_active_max, 1);
}

#[test]
fn apply_lane_dropped_reserved_slot_before_start_unblocks_higher_watermark() {
    let lane = ApplyLane::new(0, ApplyLaneKind::Refcount, 0, Arc::new(MetaMetrics::new()));
    let (lower_started_tx, lower_started_rx) = std::sync::mpsc::channel();
    let (lower_release_tx, lower_release_rx) = std::sync::mpsc::channel();
    lane.enqueue_ready(
        1,
        Box::new(move || {
            lower_started_tx.send(()).unwrap();
            lower_release_rx.recv().unwrap();
        }),
    );
    lower_started_rx.recv().unwrap();

    let reserved = lane.enqueue_reserved(2);
    let (higher_ran_tx, higher_ran_rx) = std::sync::mpsc::channel();
    lane.enqueue_ready(3, Box::new(move || higher_ran_tx.send(()).unwrap()));

    // Error returns drop an unarmed reservation. That path must publish both
    // the no-op work and the release signal even if the worker has not arrived.
    drop(reserved);
    lower_release_tx.send(()).unwrap();

    higher_ran_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("higher LSN stayed blocked after an early reserved-slot drop");
    lane.wait_for_drain();
    assert_eq!(lane.last_applied_lsn(), 3);
}

#[test]
fn apply_lane_dropped_pending_slot_unblocks_higher_watermark() {
    let lane = ApplyLane::new(0, ApplyLaneKind::L2p, 0, Arc::new(MetaMetrics::new()));
    let pending = lane.enqueue_pending(1);
    pending.wait_until_started();

    let (ran_tx, ran_rx) = std::sync::mpsc::channel();
    lane.enqueue_ready(
        2,
        Box::new(move || {
            ran_tx.send(()).unwrap();
        }),
    );
    drop(pending);

    ran_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("higher LSN stayed blocked after pending slot was dropped");
    lane.wait_for_drain();
    assert_eq!(lane.last_applied_lsn(), 2);
}

#[test]
fn apply_lane_prioritizes_ready_wal_work_with_bounded_maintenance() {
    let lane = ApplyLane::new(0, ApplyLaneKind::L2p, 0, Arc::new(MetaMetrics::new()));
    let order = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();

    let order_for_lsn1 = order.clone();
    lane.enqueue_ready(
        1,
        Box::new(move || {
            order_for_lsn1.lock().unwrap().push(1);
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        }),
    );
    started_rx.recv().unwrap();

    let order_for_maintenance = order.clone();
    lane.enqueue_maintenance(Box::new(move || {
        order_for_maintenance.lock().unwrap().push(90);
    }));

    for lsn in 2..=66 {
        let order_for_lsn = order.clone();
        let done_tx = done_tx.clone();
        lane.enqueue_ready(
            lsn,
            Box::new(move || {
                order_for_lsn.lock().unwrap().push(lsn);
                if lsn == 66 {
                    done_tx.send(()).unwrap();
                }
            }),
        );
    }
    drop(done_tx);

    release_tx.send(()).unwrap();
    done_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .unwrap();
    let mut expected: Vec<u64> = (1..=64).collect();
    expected.push(90);
    expected.extend(65..=66);
    assert_eq!(*order.lock().unwrap(), expected);
    // It counts as applied a moment after its closure returns.
    while lane.last_applied_lsn() < 66 {
        std::thread::yield_now();
    }
}

mod batch;

pub(super) fn h(n: u64) -> Hash8 {
    let mut out = [0u8; 8];
    out[..8].copy_from_slice(&n.to_be_bytes());
    out
}

pub(super) fn dv(n: u8) -> DedupValue {
    // Encode `n` as a big-endian u64 in the leading 8 bytes so
    // `head_pba()` decodes to a small integer rather than a 56-bit
    // shifted value. routes `DedupPut` through rc.stage on
    // `head_pba`, and pathological PBAs (e.g. 7e16) would otherwise
    // OOM the refcount array.
    let mut x = [0u8; 28];
    x[..8].copy_from_slice(&(n as u64).to_be_bytes());
    DedupValue(x)
}

pub(super) fn hash_full(high: u64, low: u64) -> Hash8 {
    // Mix `high` and `low` into a single 8-byte fingerprint so the
    // (high, low) pair survives the schema swap. xorshift-style mix
    // avoids accidental collisions when `low == 0` (a common case in
    // tests).
    let mixed = high.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ low;
    mixed.to_be_bytes()
}

pub(super) fn hash_bytes(high: u64, low: u64) -> Hash8 {
    // Lighter mix: top half is `high`, bottom half folds `low` in.
    let mixed = (high & 0xFFFF_FFFF_0000_0000) | (low & 0x0000_0000_FFFF_FFFF);
    mixed.to_be_bytes()
}

pub(super) fn dedup_val(n: u8) -> DedupValue {
    // Same encoding as `dv` — leading big-endian u64 so `head_pba()`
    // returns a small, refcount-array-safe value.
    let mut v = [0u8; 28];
    v[..8].copy_from_slice(&(n as u64).to_be_bytes());
    DedupValue(v)
}

mod clone_livelist_shadow;
mod clone_livelist_substrate;
mod copies;
mod core;
mod dead_list;
mod device;
mod drops;
mod free_pbas;
mod indexes;
mod lifecycle_commit;
mod lifecycle_prefold;
mod lineage_gc;
mod promotion;
mod range_delete_stress;
mod refcount_audit;
mod refcount_routing;
mod remap_range;
mod snapshot_refcounts;
mod sync_poison;
mod volume;
