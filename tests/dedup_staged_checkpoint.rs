//! Crash consistency of the staged dedup index: dedup mutations stage per
//! BFG and reach the cuckoo only through the checkpoint that also publishes
//! their refcount deltas. Whatever the crash point, a reopen must see the
//! dedup index AND the refcount ledger of the same (last published)
//! checkpoint — never an entry without its `+1`, never a `+1` (or a delete's
//! missing `-1`) without its entry. That drift is what let the GC free
//! still-dedup-targeted blocks.

use std::collections::HashMap;

use onyx_metadb::{Config, Db, DedupValue};
use tempfile::TempDir;

const DEDUP_VALUE_SIZE: usize = 28;

fn cfg(path: &std::path::Path) -> Config {
    Config::new(path)
}

/// A `DedupValue` whose `head_pba()` is `pba`; `tag` makes values for the
/// same PBA compare unequal.
fn dv(pba: u64, tag: u8) -> DedupValue {
    let mut b = [0u8; DEDUP_VALUE_SIZE];
    b[..8].copy_from_slice(&pba.to_be_bytes());
    b[8] = tag;
    DedupValue::new(b)
}

fn h(byte: u8) -> [u8; 8] {
    [byte; 8]
}

/// Reference model: the logical index plus the refcount it implies (each
/// entry holds one reference on its head PBA).
#[derive(Clone, Default, PartialEq, Debug)]
struct Model {
    entries: HashMap<u8, DedupValue>,
}

impl Model {
    fn rc(&self, pba: u64) -> u32 {
        self.entries
            .values()
            .filter(|v| v.head_pba() == pba)
            .count() as u32
    }
}

fn assert_matches(db: &Db, model: &Model, hashes: u8, pbas: std::ops::Range<u64>, ctx: &str) {
    for hb in 0..hashes {
        assert_eq!(
            db.get_dedup(&h(hb)).unwrap(),
            model.entries.get(&hb).copied(),
            "{ctx}: dedup entry for hash {hb}"
        );
    }
    for pba in pbas {
        assert_eq!(
            db.get_refcount(pba).unwrap(),
            model.rc(pba),
            "{ctx}: refcount of pba {pba}"
        );
    }
}

#[test]
fn staged_put_round_trip_then_durable() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::create_with_config(cfg(dir.path())).unwrap();
        db.put_dedup(h(1), dv(100, 0)).unwrap();
        // Read-your-writes through the staging layer.
        assert_eq!(db.get_dedup(&h(1)).unwrap(), Some(dv(100, 0)));
        assert_eq!(db.get_refcount(100).unwrap(), 1);
        db.flush().unwrap();
        assert_eq!(db.get_dedup(&h(1)).unwrap(), Some(dv(100, 0)));
        assert_eq!(db.get_refcount(100).unwrap(), 1);
    }
    let db = Db::open_with_config(cfg(dir.path())).unwrap();
    assert_eq!(db.get_dedup(&h(1)).unwrap(), Some(dv(100, 0)));
    assert_eq!(db.get_refcount(100).unwrap(), 1);
}

#[test]
fn overwrite_and_delete_rc_transitions() {
    let dir = TempDir::new().unwrap();
    let db = Db::create_with_config(cfg(dir.path())).unwrap();
    db.put_dedup(h(7), dv(200, 0)).unwrap();
    assert_eq!(db.get_refcount(200).unwrap(), 1);
    // old_pba resolves through the staging-aware read, so the transition is
    // exact while the first put is still staged.
    db.put_dedup(h(7), dv(201, 1)).unwrap();
    assert_eq!(db.get_dedup(&h(7)).unwrap(), Some(dv(201, 1)));
    assert_eq!(db.get_refcount(200).unwrap(), 0);
    assert_eq!(db.get_refcount(201).unwrap(), 1);
    db.delete_dedup(h(7)).unwrap();
    assert_eq!(db.get_dedup(&h(7)).unwrap(), None);
    assert_eq!(db.get_refcount(201).unwrap(), 0);
    db.flush().unwrap();
    assert_eq!(db.get_dedup(&h(7)).unwrap(), None);
    assert_eq!(db.get_refcount(200).unwrap(), 0);
    assert_eq!(db.get_refcount(201).unwrap(), 0);
}

#[test]
fn crash_without_flush_drops_dedup_and_rc_together() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::create_with_config(cfg(dir.path())).unwrap();
        db.put_dedup(h(1), dv(300, 0)).unwrap();
        db.flush().unwrap();
        db.put_dedup(h(9), dv(300, 1)).unwrap();
        db.delete_dedup(h(1)).unwrap();
        assert_eq!(db.get_refcount(300).unwrap(), 1);
        // Drop WITHOUT flush: the staged put + delete and their rc deltas
        // are lost together.
    }
    let db = Db::open_with_config(cfg(dir.path())).unwrap();
    assert_eq!(db.get_dedup(&h(1)).unwrap(), Some(dv(300, 0)), "delete lost");
    assert_eq!(db.get_dedup(&h(9)).unwrap(), None, "put lost");
    assert_eq!(db.get_refcount(300).unwrap(), 1, "rc of the published state");
}

/// Randomized: a pseudo-random op stream over a small key space (overwrites,
/// deletes, re-puts, shared PBAs), checkpointed at random points and crashed
/// (dropped without a flush) at random points. After every reopen the index
/// and the ledger must equal the model as of the last successful flush.
#[test]
fn randomized_crashes_keep_dedup_and_rc_on_the_same_checkpoint() {
    const HASHES: u8 = 24;
    const PBAS: u64 = 16;
    const PBA_BASE: u64 = 5000;
    let dir = TempDir::new().unwrap();
    let mut db = Db::create_with_config(cfg(dir.path())).unwrap();
    let mut live = Model::default();
    let mut durable = Model::default();
    let mut state: u64 = 0x1234_5678_9abc_def0;
    let mut next = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state >> 33
    };
    let mut crashes = 0;
    for _ in 0..3000 {
        let hb = (next() % HASHES as u64) as u8;
        match next() % 20 {
            0 => {
                db.flush().unwrap();
                durable = live.clone();
            }
            1 => {
                drop(db);
                db = Db::open_with_config(cfg(dir.path())).unwrap();
                live = durable.clone();
                assert_matches(&db, &live, HASHES, PBA_BASE..PBA_BASE + PBAS, "after crash");
                crashes += 1;
            }
            2..=6 => {
                db.delete_dedup(h(hb)).unwrap();
                live.entries.remove(&hb);
            }
            _ => {
                let pba = PBA_BASE + next() % PBAS;
                let value = dv(pba, (next() % 251) as u8);
                db.put_dedup(h(hb), value).unwrap();
                live.entries.insert(hb, value);
            }
        }
    }
    assert!(crashes > 10, "the stream must have crashed repeatedly");
    assert_matches(&db, &live, HASHES, PBA_BASE..PBA_BASE + PBAS, "final live");
    db.flush().unwrap();
    drop(db);
    let db = Db::open_with_config(cfg(dir.path())).unwrap();
    assert_matches(&db, &live, HASHES, PBA_BASE..PBA_BASE + PBAS, "final reopen");
}
