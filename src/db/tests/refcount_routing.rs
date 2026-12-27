use super::*;

use crate::refcount::{GROUP_PBAS, RcKeys};

const GROUP: u64 = GROUP_PBAS as u64;

fn dedup_value_for_pba(pba: Pba) -> DedupValue {
    let mut bytes = [0u8; 28];
    bytes[..8].copy_from_slice(&pba.to_be_bytes());
    DedupValue(bytes)
}

#[test]
fn blocks_that_may_share_a_page_belong_to_one_shard() {
    const SHARDS: usize = 16;
    let first = 17 * GROUP;
    let owner = RcKeys::route(first, SHARDS);
    assert!((first..first + GROUP).all(|pba| RcKeys::route(pba, SHARDS) == owner));
}

#[test]
fn planner_and_live_dedup_apply_use_the_same_shard() {
    let (_dir, db) = mk_db_with_shards(16);
    let pba = 41 * GROUP + 73;
    let value = dedup_value_for_pba(pba);
    let op = WalOp::DedupPut {
        hash: h(0xabc),
        value,
        old_pba: None,
    };
    let volumes = db.volumes.read().clone();
    let plan = db
        .build_lane_dispatch_plan(&volumes, std::slice::from_ref(&op))
        .unwrap();
    let expected = db.refcount_shard_for(pba);

    for (sid, enqueued) in plan.rc_enqueued.iter().copied().enumerate() {
        assert_eq!(enqueued, sid == expected, "planner RC footprint mismatch");
    }
    db.commit_ops(&[op]).unwrap();
    db.wait_apply_idle();
    assert_eq!(db.get_refcount(pba).unwrap(), 1);
    for (sid, shard) in db.refcount_shards.iter().enumerate() {
        if sid == expected {
            assert_eq!(shard.rc.get(pba).unwrap(), 1, "live apply missed the shard");
        } else {
            assert_eq!(shard.rc.pending_delta_count(), 0, "live apply hit shard {sid} too");
        }
    }
}

#[test]
fn blocks_that_are_all_in_use_take_one_page_per_group() {
    let (_dir, db) = mk_db_with_shards(16);
    let first = 23 * GROUP;

    db.commit_promotion_chunk(0, (first..first + GROUP).collect(), None).unwrap();
    db.flush().unwrap();

    let allocated: usize = db
        .refcount_shards
        .iter()
        .map(|shard| shard.rc.allocated_data_pages())
        .sum();
    assert_eq!(allocated, 1);
}

#[test]
fn counts_and_freed_blocks_survive_reopening() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut cfg = Config::new(dir.path());
    cfg.shards_per_partition = 16;
    let pba0 = 31 * GROUP + 7;
    let pba1 = 31 * GROUP + 209;

    {
        let db = Db::create_with_config(cfg.clone()).unwrap();
        assert_eq!(db.refcount_shard_for(pba0), db.refcount_shard_for(pba1));
        db.incref_pba(pba0, 1).unwrap();
        db.incref_pba(pba1, 2).unwrap();
        db.flush().unwrap();
    }

    {
        let db = Db::open_with_config(cfg.clone()).unwrap();
        assert_eq!(db.get_refcount(pba0).unwrap(), 1);
        assert_eq!(db.get_refcount(pba1).unwrap(), 2);
        match db.commit_free_pbas(0, &[pba0]).unwrap() {
            ApplyOutcome::FreePbas { freed_pbas } => assert_eq!(freed_pbas.as_ref(), &[pba0]),
            other => panic!("expected FreePbas outcome, got {other:?}"),
        }
        db.flush().unwrap();
    }

    let reopened = Db::open_with_config(cfg).unwrap();
    assert_eq!(reopened.get_refcount(pba0).unwrap(), 0);
    assert_eq!(reopened.get_refcount(pba1).unwrap(), 2);
    let report = reopened
        .verify(crate::verify::VerifyOptions::default())
        .unwrap();
    assert!(report.manifest_body_version.is_some());
}

/// Read as another shard, or as one of another number of shards, the same pages
/// would give plausible counts for the wrong blocks.
#[test]
fn a_shard_opened_as_another_one_is_refused() {
    let (_dir, db) = mk_db_with_shards(4);
    let root = db.refcount_shards[1].rc.meta_page_id();
    let open = |shard, shards| {
        crate::refcount::RcShard::open(
            db.page_store.clone(),
            db.page_cache.clone(),
            RcKeys::new(shard, shards),
            root,
        )
    };
    assert!(open(1, 4).is_ok());
    assert!(open(2, 4).is_err());
    assert!(open(1, 8).is_err());
}
