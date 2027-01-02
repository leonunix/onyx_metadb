use super::*;

#[test]
fn iter_refcounts_empty_db_returns_empty() {
    let (_d, db) = mk_db();
    let items: Vec<_> = db
        .iter_refcounts()
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert!(items.is_empty());
}

#[test]
fn iter_refcounts_emits_all_entries_sorted_by_pba() {
    let (_d, db) = mk_db();
    for (pba, delta) in [(100u64, 7u32), (50, 3), (200, 1), (10, 5)] {
        db.incref_pba(pba, delta).unwrap();
    }
    let items: Vec<(Pba, u32)> = db
        .iter_refcounts()
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(items, vec![(10, 5), (50, 3), (100, 7), (200, 1)]);
}

#[test]
fn iter_refcounts_hides_decremented_to_zero() {
    let (_d, db) = mk_db();
    db.incref_pba(42, 2).unwrap();
    db.decref_pba(42, 2).unwrap(); // rc back to 0 → row removed
    db.incref_pba(99, 1).unwrap();
    let items: Vec<(Pba, u32)> = db
        .iter_refcounts()
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(items, vec![(99, 1)]);
}

#[test]
fn iter_dedup_empty_db_returns_empty() {
    let (_d, db) = mk_db();
    let items: Vec<_> = db
        .iter_dedup()
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert!(items.is_empty());
}

#[test]
fn iter_dedup_emits_live_puts_and_hides_tombstones() {
    let (_d, db) = mk_db();
    let h1 = h(1);
    let h2 = h(2);
    let h3 = h(3);
    db.put_dedup(h1, dv(1)).unwrap();
    db.put_dedup(h2, dv(2)).unwrap();
    db.put_dedup(h3, dv(3)).unwrap();
    db.delete_dedup(h2).unwrap();
    let items: Vec<_> = db
        .iter_dedup()
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    let keys: Vec<Hash8> = items.iter().map(|(k, _)| *k).collect();
    assert!(keys.contains(&h1));
    assert!(!keys.contains(&h2));
    assert!(keys.contains(&h3));
    assert_eq!(keys.len(), 2);
}

#[test]
fn compare_delete_dedup_requires_exact_current_value() {
    let (_d, db) = mk_db();
    let hash = h(11);
    let old = dv(1);
    let other = dv(2);

    db.put_dedup(hash, old).unwrap();
    assert!(!db.compare_delete_dedup(hash, other).unwrap());
    assert_eq!(db.get_dedup(&hash).unwrap(), Some(old));

    assert!(db.compare_delete_dedup(hash, old).unwrap());
    assert_eq!(db.get_dedup(&hash).unwrap(), None);
}

#[test]
fn compare_put_dedup_requires_exact_current_value() {
    let (_d, db) = mk_db();
    let hash = h(12);
    let old = dv(3);
    let new = dv(4);
    let other = dv(5);

    db.put_dedup(hash, old).unwrap();
    assert!(!db.compare_put_dedup(hash, other, new).unwrap());
    assert_eq!(db.get_dedup(&hash).unwrap(), Some(old));

    assert!(db.compare_put_dedup(hash, old, new).unwrap());
    assert_eq!(db.get_dedup(&hash).unwrap(), Some(new));
}

#[test]
fn iter_dedup_survives_flush_and_reopen() {
    let dir = TempDir::new().unwrap();
    let h1 = h(7);
    let h2 = h(8);
    {
        let db = Db::create(dir.path()).unwrap();
        db.put_dedup(h1, dv(1)).unwrap();
        db.put_dedup(h2, dv(2)).unwrap();
        db.flush().unwrap();
    }
    let db = Db::open(dir.path()).unwrap();
    let items: Vec<_> = db
        .iter_dedup()
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(items.len(), 2);
}

// WAL-free recovery: `flush_prunes_checkpointed_wal_segments` tested
// post-checkpoint WAL segment pruning — the WAL is gone.

#[test]
fn range_stream_matches_range() {
    let (_d, db) = mk_db();
    for i in 0u64..20 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    let lazy: Vec<_> = db
        .range_stream(0, 5..15)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    let eager: Vec<_> = db
        .range(0, 5..15)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(lazy, eager);
    assert_eq!(lazy.len(), 10);
}

#[test]
fn range_stream_routes_per_volume() {
    let (_d, db) = mk_db();
    let a = db.create_volume().unwrap();
    db.insert(0, 1, v(0)).unwrap();
    db.insert(a, 1, v(1)).unwrap();
    let on_boot: Vec<_> = db
        .range_stream(0, ..)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    let on_a: Vec<_> = db
        .range_stream(a, ..)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(on_boot, vec![(1, v(0))]);
    assert_eq!(on_a, vec![(1, v(1))]);
}

#[test]
fn scan_range_unordered_visits_range_without_materialising_sorted_iter() {
    let (_d, db) = mk_db();
    for i in 0u64..64 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    let mut got = Vec::new();
    db.scan_range_unordered(0, 7..23, |lba, value| {
        got.push((lba, value));
        Ok(())
    })
    .unwrap();
    got.sort_unstable_by_key(|(lba, _)| *lba);
    let expected: Vec<_> = (7u64..23).map(|lba| (lba, v(lba as u8))).collect();
    assert_eq!(got, expected);
}

#[test]
fn scan_range_unordered_chunked_visits_each_chunk() {
    let (_d, db) = mk_db();
    for i in 0u64..64 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    let mut got = Vec::new();
    db.scan_range_unordered_chunked(0, 7, 23, 5, |lba, value| {
        got.push((lba, value));
        Ok(())
    })
    .unwrap();
    got.sort_unstable_by_key(|(lba, _)| *lba);
    let expected: Vec<_> = (7u64..23).map(|lba| (lba, v(lba as u8))).collect();
    assert_eq!(got, expected);
}

/// The restart scan reports exactly what volumes, clones and snapshots reach,
/// folded or still buffered, and reads a page they share only once.
#[test]
fn scan_l2p_reachable_parallel_covers_volumes_and_snapshots() {
    let (_d, db) = mk_db();
    let val = |n: u64| {
        let mut value = L2pValue::ZERO;
        value.0[..8].copy_from_slice(&n.to_be_bytes());
        value
    };
    let small = db.create_volume().unwrap();
    db.create_volume().unwrap();
    db.insert(small, 5, val(1)).unwrap();
    // 128 LBAs per leaf x 256 leaves per level-1 page: reaches level 2.
    let lbas: Vec<u64> = (0..6_000).chain((0..400).map(|i| 40_000 + i * 997)).collect();
    for &lba in &lbas {
        db.insert(0, lba, val(1_000_000 + lba)).unwrap();
    }
    let snapshot = db.take_snapshot(0).unwrap();
    db.clone_volume(snapshot).unwrap();
    // Overwritten: only the snapshot and the clone still hold the old values.
    for lba in (0..6_000).step_by(1_500) {
        db.insert(0, lba, val(2_000_000 + lba)).unwrap();
    }
    db.flush().unwrap();
    db.insert(0, 7, val(3_000_000)).unwrap();

    let mut want: Vec<u64> = lbas.iter().map(|lba| 1_000_000 + lba).collect();
    want.extend((0..6_000).step_by(1_500).map(|lba| 2_000_000 + lba));
    want.extend([1, 3_000_000]);
    want.sort_unstable();
    for threads in [1, 2, 7] {
        let seen = std::sync::Mutex::new(Vec::new());
        db.scan_l2p_reachable_parallel(threads, |value| {
            seen.lock().unwrap().push(value.head_pba());
            Ok(())
        })
        .unwrap();
        let mut seen = seen.into_inner().unwrap();
        // Shared leaves once; the four rewritten leaves exist twice.
        assert!(seen.len() <= want.len() + 4 * 128, "{} values", seen.len());
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen, want, "threads {threads}");
    }
}

/// What a half-dropped snapshot has given up is in use no more, to the LBA: a restart that
/// still counts it keeps those blocks for nothing. A snapshot that has the same pages and
/// was not dropped needs all of them.
#[test]
fn scan_l2p_reachable_parallel_leaves_out_what_a_snapshot_gave_up() {
    let val = |n: u64| {
        let mut value = L2pValue::ZERO;
        value.0[..8].copy_from_slice(&n.to_be_bytes());
        value
    };
    let lbas: Vec<u64> = (0..2_000).chain((0..400).map(|i| 40_000 + i * 9_973)).collect();
    let mut ends = vec![0, 1, 130, 511, 512, 700, 40_000, 524_288, 524_289, 1_200_000];
    ends.push(Lba::MAX);
    for kept in [false, true] {
        let (_d, db) = mk_db();
        for &lba in &lbas {
            db.insert(0, lba, val(1_000_000_000 + lba)).unwrap();
        }
        let dropped = db.take_snapshot(0).unwrap();
        if kept {
            db.take_snapshot(0).unwrap();
        }
        for &lba in &lbas {
            db.insert(0, lba, val(2_000_000_000 + lba)).unwrap();
        }
        db.flush().unwrap();
        for &end in &ends {
            db.manifest_state.lock().manifest.release_snapshot_below(dropped, end).unwrap();
            let mut want: Vec<u64> = lbas.iter().map(|lba| 2_000_000_000 + lba).collect();
            let held = lbas.iter().filter(|&&lba| kept || lba >= end);
            want.extend(held.map(|lba| 1_000_000_000 + lba));
            want.sort_unstable();
            let seen = std::sync::Mutex::new(Vec::new());
            db.scan_l2p_reachable_parallel(3, |value| {
                seen.lock().unwrap().push(value.head_pba());
                Ok(())
            })
            .unwrap();
            let mut seen = seen.into_inner().unwrap();
            seen.sort_unstable();
            seen.dedup();
            assert!(seen == want, "below {end}, kept {kept}: {} of {}", seen.len(), want.len());
        }
    }
}

/// Nothing waits for a scan that runs next to the load, and what it was called for stays what
/// it was, whatever happens to the volume meanwhile.
#[test]
fn scan_l2p_reachable_now_keeps_nobody_waiting() {
    let val = |n: u64| {
        let mut value = L2pValue::ZERO;
        value.0[..8].copy_from_slice(&n.to_be_bytes());
        value
    };
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::new(dir.path());
    cfg.l2p_buffer_enabled = true;
    let db = Db::create_with_config(cfg).unwrap();
    let lbas: Vec<u64> = (0..6_000).chain((0..400).map(|i| 40_000 + i * 997)).collect();
    let write = |db: &Db, round: u64| {
        for &lba in &lbas {
            db.insert(0, lba, val(round * 1_000_000 + lba)).unwrap();
        }
    };
    write(&db, 1);
    db.flush().unwrap();

    let within = std::time::Duration::from_secs(60);
    let (began, has_begun) = std::sync::mpsc::channel();
    let (go_on, may_go_on) = std::sync::mpsc::channel();
    let may_go_on = std::sync::Mutex::new(Some(may_go_on));
    let seen = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        let scan = scope.spawn(|| {
            db.scan_l2p_reachable_now(3, |_, _, value| {
                if let Some(may_go_on) = may_go_on.lock().unwrap().take() {
                    began.send(()).unwrap();
                    may_go_on.recv_timeout(within).expect("something waits for the scan");
                }
                seen.lock().unwrap().push(value.head_pba());
                Ok(())
            })
        });
        has_begun.recv_timeout(within).unwrap();
        for round in 2..8 {
            write(&db, round);
            db.flush().unwrap();
            db.take_snapshot(0).unwrap();
        }
        go_on.send(()).unwrap();
        scan.join().unwrap().unwrap();
    });
    let mut seen = seen.into_inner().unwrap();
    seen.sort_unstable();
    seen.dedup();
    let missing = lbas.iter().filter(|&&lba| seen.binary_search(&(1_000_000 + lba)).is_err());
    assert_eq!(missing.count(), 0);
}

/// A mapping that a volume loses while the scan is on its way to it is in the snapshot that was
/// taken before that.
#[test]
fn scan_l2p_reachable_finds_what_goes_into_a_snapshot_meanwhile() {
    use crate::db::l2p::TEST_SCAN_STEP;
    for holds_shards in [false, true] {
        for when in 0..2 {
            let (_d, db) = mk_db();
            for lba in 0..2_000 {
                db.insert(0, lba, v((lba % 200) as u8)).unwrap();
            }
            let (busy, mut step) = (db.clone(), 0);
            TEST_SCAN_STEP.set(Some(Box::new(move || {
                if step == when {
                    busy.take_snapshot(0).unwrap();
                    for lba in 0..2_000 {
                        busy.insert(0, lba, v(255)).unwrap();
                    }
                    busy.flush().unwrap();
                }
                step += 1;
            })));
            let seen = std::sync::Mutex::new(std::collections::HashSet::new());
            let note = |value: L2pValue| {
                seen.lock().unwrap().insert(value.0);
                Ok(())
            };
            if holds_shards {
                db.scan_l2p_reachable_parallel(1, note).unwrap();
            } else {
                db.scan_l2p_reachable_now(1, |_, _, value| note(value)).unwrap();
            }
            TEST_SCAN_STEP.set(None);
            let seen = seen.into_inner().unwrap();
            let missing = (0..200).filter(|&n| !seen.contains(&v(n).0)).count();
            assert_eq!(missing, 0, "step {when}, holds_shards {holds_shards}");
        }
    }
}

/// What the scan says about where a value is can be asked again, also of a snapshot, of a clone
/// and of what is not folded yet, and there is an answer when the tree is gone.
#[test]
fn scan_l2p_reachable_now_tells_where_it_found_something() {
    let val = |n: u64| {
        let mut value = L2pValue::ZERO;
        value.0[..8].copy_from_slice(&n.to_be_bytes());
        value
    };
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::new(dir.path());
    cfg.l2p_buffer_enabled = true;
    let db = Db::create_with_config(cfg).unwrap();
    let volume = db.create_volume().unwrap();
    let lbas: Vec<u64> = (0..3_000).chain((0..200).map(|i| 40_000 + i * 997)).collect();
    let write = |volume, round: u64, every: usize| {
        for &lba in lbas.iter().step_by(every) {
            db.insert(volume, lba, val(round * 1_000_000 + lba)).unwrap();
        }
    };
    write(volume, 1, 1);
    let snapshot = db.take_snapshot(volume).unwrap();
    let clone = db.clone_volume(snapshot).unwrap();
    write(volume, 2, 2);
    write(clone, 3, 3);
    db.flush().unwrap();
    write(volume, 4, 5);

    let found = std::sync::Mutex::new(std::collections::HashMap::new());
    db.scan_l2p_reachable_now(3, |tree, lba, value| {
        assert_eq!(value.head_pba() % 1_000_000, lba);
        found.lock().unwrap().insert(value.head_pba(), (tree, lba));
        Ok(())
    })
    .unwrap();
    let found = found.into_inner().unwrap();
    let mut trees = std::collections::HashSet::new();
    let mut same = 0;
    for (&pba, &(tree, lba)) in &found {
        trees.insert(tree);
        let now = db.get_in(tree, &[lba, lba + 100_000_000]).unwrap().unwrap();
        let now: Vec<_> = now.iter().map(|value| value.map(|value| value.head_pba())).collect();
        assert_eq!(now[1], None);
        same += usize::from(now[0] == Some(pba));
        // The buffer may have something newer than what the scan found in the tree.
        let is_newer = now[0] > Some(pba) && !matches!(tree, Tree::Snapshot(_));
        assert!(now[0] == Some(pba) || is_newer, "{tree:?} {pba}: {now:?}");
    }
    assert!(same >= lbas.len(), "{same}");
    assert!(trees.contains(&Tree::Head(volume)) && trees.contains(&Tree::Head(clone)), "{trees:?}");
    for tree in [Tree::Head(volume), Tree::Snapshot(snapshot), Tree::Head(clone)] {
        let all = db.get_in(tree, &lbas).unwrap().unwrap();
        assert!(all.iter().all(|value| found.contains_key(&value.unwrap().head_pba())));
    }

    db.drop_volume(clone).unwrap().unwrap();
    db.drop_snapshot(snapshot).unwrap().unwrap();
    assert_eq!(db.get_in(Tree::Head(clone), &[0]).unwrap(), None);
    assert_eq!(db.get_in(Tree::Snapshot(snapshot), &[0]).unwrap(), None);
}

/// An error from the visitor stops the scan and is returned.
#[test]
fn scan_l2p_reachable_parallel_returns_the_visitor_error() {
    let (_d, db) = mk_db();
    for lba in 0u64..2_000 {
        db.insert(0, lba, v((lba / 1_000) as u8)).unwrap();
    }
    db.flush().unwrap();
    for threads in [1, 4] {
        let err = db
            .scan_l2p_reachable_parallel(threads, |value| match value == v(1) {
                true => Err(MetaDbError::Corruption("stop here".into())),
                false => Ok(()),
            })
            .unwrap_err();
        assert!(err.to_string().contains("stop here"), "{err}");
    }
}

// -------- refcount + dedup integration --------

#[test]
fn refcount_fresh_pba_reads_as_zero() {
    let (_d, db) = mk_db();
    assert_eq!(db.get_refcount(1234).unwrap(), 0);
}

#[test]
fn incref_and_decref_roundtrip() {
    let (_d, db) = mk_db();
    assert_eq!(db.incref_pba(42, 1).unwrap(), 1);
    assert_eq!(db.incref_pba(42, 1).unwrap(), 2);
    assert_eq!(db.incref_pba(42, 3).unwrap(), 5);
    assert_eq!(db.get_refcount(42).unwrap(), 5);
    assert_eq!(db.decref_pba(42, 2).unwrap(), 3);
    assert_eq!(db.decref_pba(42, 3).unwrap(), 0);
    // Row should be gone.
    assert_eq!(db.get_refcount(42).unwrap(), 0);
}

// `decref_underflow_errors` removed — `Db::decref_pba` now
// drives `commit_free_pbas` which never underflows (rc>0 → decref by 1;
// rc==0 → exclusive surface, no error). The underlying refcount
// overflow/underflow guard is covered by the rc shard's own unit tests
// in `src/refcount/`.
//
// `incref_overflow_errors` removed — `Db::incref_pba` now drives
// `commit_promotion_chunk` so driving u32::MAX worth of staged ops
// requires hundreds of lifecycle records and would take minutes. The
// overflow guard sits in `RcShard::stage` / `apply_delta_pure` and is
// covered by `refcount::apply_delta_tests::overflow_errors`.

#[test]
fn refcount_survives_flush_and_reopen() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::create(dir.path()).unwrap();
        for pba in 0u64..100 {
            db.incref_pba(pba, (pba as u32 % 7) + 1).unwrap();
        }
        db.flush().unwrap();
    }
    let db = Db::open(dir.path()).unwrap();
    for pba in 0u64..100 {
        assert_eq!(
            db.get_refcount(pba).unwrap(),
            (pba as u32 % 7) + 1,
            "pba {pba} mismatch after reopen",
        );
    }
}

#[test]
fn dedup_put_get_roundtrip_via_memtable() {
    let (_d, db) = mk_db();
    db.put_dedup(h(1), dv(10)).unwrap();
    db.put_dedup(h(2), dv(20)).unwrap();
    assert_eq!(db.get_dedup(&h(1)).unwrap(), Some(dv(10)));
    assert_eq!(db.get_dedup(&h(2)).unwrap(), Some(dv(20)));
    assert_eq!(db.get_dedup(&h(3)).unwrap(), None);
}

#[test]
fn dedup_put_guarded_respects_refcount_guard() {
    let (_d, db) = mk_db();
    let live_hash = h(10);
    let dead_hash = h(11);
    db.incref_pba(123, 1).unwrap();

    let mut live_tx = db.begin();
    live_tx.put_dedup_guarded(live_hash, dv(10), 123, 1);
    live_tx.commit().unwrap();

    let mut dead_tx = db.begin();
    dead_tx.put_dedup_guarded(dead_hash, dv(11), 124, 1);
    dead_tx.commit().unwrap();

    assert_eq!(db.get_dedup(&live_hash).unwrap(), Some(dv(10)));
    assert_eq!(db.get_dedup(&dead_hash).unwrap(), None);
}

#[test]
fn dedup_delete_tombstones_key() {
    let (_d, db) = mk_db();
    db.put_dedup(h(1), dv(10)).unwrap();
    db.delete_dedup(h(1)).unwrap();
    assert_eq!(db.get_dedup(&h(1)).unwrap(), None);
}

#[test]
fn dedup_flush_to_l0_then_read() {
    let (_d, db) = mk_db();
    for i in 0u64..50 {
        db.put_dedup(h(i), dv(i as u8)).unwrap();
    }
    db.flush().unwrap();
    for i in 0u64..50 {
        assert_eq!(db.get_dedup(&h(i)).unwrap(), Some(dv(i as u8)));
    }
}

// `dedup_flush_to_l0_flushes_reverse_index_too` retired alongside the
// paged_reverse module (manifest v9 / WAL 0xB3).

#[test]
fn dedup_survives_flush_and_reopen() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::create(dir.path()).unwrap();
        for i in 0u64..100 {
            db.put_dedup(h(i), dv(i as u8)).unwrap();
        }
        db.flush().unwrap();
        for i in 100u64..200 {
            db.put_dedup(h(i), dv((i % 255) as u8)).unwrap();
        }
        db.flush().unwrap();
    }
    let db = Db::open(dir.path()).unwrap();
    for i in 0u64..100 {
        assert_eq!(db.get_dedup(&h(i)).unwrap(), Some(dv(i as u8)));
    }
    for i in 100u64..200 {
        assert_eq!(db.get_dedup(&h(i)).unwrap(), Some(dv((i % 255) as u8)));
    }
}

#[test]
fn take_snapshot_captures_refcount_state() {
    let (_d, db) = mk_db();
    for pba in 0u64..50 {
        db.incref_pba(pba, 1).unwrap();
    }
    let _snap = db.take_snapshot(0).unwrap();
    // Overwrite refcount state after the snapshot.
    for pba in 0u64..50 {
        db.incref_pba(pba, 1).unwrap();
    }
    for pba in 0u64..50 {
        assert_eq!(db.get_refcount(pba).unwrap(), 2);
    }
    // .5b retired refcount snapshots; v6 SnapshotEntry no
    // longer carries refcount fields at all. L2P roots page is still
    // allocated because L2P tree IS snapshotted.
    let snap_entry = &db.snapshots()[0];
    assert_ne!(snap_entry.l2p_roots_page, crate::types::NULL_PAGE);
    assert_eq!(snap_entry.vol_ord, BOOTSTRAP_VOLUME_ORD);
}

#[test]
fn drop_snapshot_releases_refcount_state() {
    let (_d, db) = mk_db();
    for pba in 0u64..200 {
        db.incref_pba(pba, 1).unwrap();
    }
    db.flush().unwrap();
    let s = db.take_snapshot(0).unwrap();
    for pba in 0u64..200 {
        db.incref_pba(pba, 1).unwrap();
    }
    db.flush().unwrap();
    // This test has no L2P inserts between take/drop, so the L2P
    // tree never diverges and no tree pages hit rc=0 during the
    // drop. The WAL-logged drop just decrements the shared root's
    // rc back to 1; `pages_freed` is 0 because the only page that
    // becomes orphan (`entry.l2p_roots_page`) is deliberately left
    // for the next flush + reclaim pass rather than freed inline
    // (see `drop_snapshot` for why). The invariant we still care
    // about is that refcount state is preserved end-to-end.
    let _ = db.drop_snapshot(s).unwrap().unwrap();
    for pba in 0u64..200 {
        assert_eq!(db.get_refcount(pba).unwrap(), 2);
    }
}

// -------- post-flush durability --------
//
// WAL-free recovery: the historical `*_survive_reopen_without_flush` tests
// exercised WAL replay across reopen and have been removed alongside
// the WAL subsystem. `refcount_writes_survive_reopen_without_flush`
// stays because refcount shards persist data pages synchronously per
// op and survive reopen without any journal involvement.

#[test]
fn refcount_writes_survive_reopen_without_flush() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::create(dir.path()).unwrap();
        for pba in 0u64..100 {
            db.incref_pba(pba, (pba as u32 % 3) + 1).unwrap();
        }
    }
    let db = Db::open(dir.path()).unwrap();
    for pba in 0u64..100 {
        assert_eq!(db.get_refcount(pba).unwrap(), (pba as u32 % 3) + 1);
    }
}

#[test]
fn multi_op_tx_commits_atomically_and_all_ops_visible() {
    let (_d, db) = mk_db();
    let mut tx = db.begin();
    tx.insert(0, 1, v(1));
    tx.insert(0, 2, v(2));
    tx.put_dedup(h(1), dv(9));
    let lsn = tx.commit().unwrap();
    assert!(lsn >= 1);
    // The hot-path commit emits `DedupPut` alongside L2P ops, which
    // routes the dedup apply through the async lane (production
    // semantic is eventual-consistency for the dedup hint table).
    // Drain so the read-after-write assertion below observes the put.
    db.wait_apply_idle();
    assert_eq!(db.get(0, 1).unwrap(), Some(v(1)));
    assert_eq!(db.get(0, 2).unwrap(), Some(v(2)));
    assert_eq!(db.get_dedup(&h(1)).unwrap(), Some(dv(9)));
}

// WAL-free recovery: `multi_op_tx_survives_reopen_all_or_nothing` tested
// WAL-record atomicity across reopen — the WAL is gone. Multi-op tx
// atomicity within a single commit is still covered by
// `multi_op_tx_commits_atomically_and_all_ops_visible` (the
// in-memory variant directly above).

#[test]
fn last_applied_lsn_advances_per_commit() {
    let (_d, db) = mk_db();
    let before = db.last_applied_lsn();
    db.insert(0, 1, v(1)).unwrap();
    let after_one = db.last_applied_lsn();
    assert!(after_one > before);
    db.incref_pba(100, 1).unwrap();
    let after_two = db.last_applied_lsn();
    assert!(after_two > after_one);
}

#[test]
fn checkpoint_advances_on_flush() {
    let dir = TempDir::new().unwrap();
    let db = Db::create(dir.path()).unwrap();
    for i in 0u64..10 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    let applied = db.last_applied_lsn();
    assert_eq!(db.manifest().checkpoint_lsn, 0);
    db.flush().unwrap();
    assert_eq!(db.manifest().checkpoint_lsn, applied);
}

#[test]
fn unlogged_commit_survives_reopen_after_flush() {
    let dir = TempDir::new().unwrap();
    let applied = {
        let mut cfg = Config::new(dir.path());
        cfg.unlogged_commits_enabled = true;
        let db = Db::create_with_config(cfg).unwrap();
        let mut tx = db.begin();
        tx.insert(0, 7, v(7));
        let (lsn, outcomes) = tx.commit_unlogged_with_outcomes().unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(db.last_applied_lsn(), lsn);
        db.flush().unwrap();
        assert_eq!(db.manifest().checkpoint_lsn, lsn);
        lsn
    };
    let mut cfg = Config::new(dir.path());
    cfg.unlogged_commits_enabled = true;
    let db = Db::open_with_config(cfg).unwrap();
    assert_eq!(db.last_applied_lsn(), applied);
    assert_eq!(db.get(0, 7).unwrap(), Some(v(7)));
}

#[test]
fn empty_tx_commit_is_noop() {
    let (_d, db) = mk_db();
    let tx = db.begin();
    let lsn = tx.commit().unwrap();
    assert_eq!(lsn, db.last_applied_lsn());
    assert_eq!(db.last_applied_lsn(), 0);
}

// WAL-free recovery: `reopen_replay_advances_last_applied` exercised WAL
// replay of `last_applied_lsn` advancement across reopen — the WAL
// is gone. Buffer-mode reopen resumes at `manifest.checkpoint_lsn`,
// which is tested by `checkpoint_advances_on_flush` (live commit)
// and the flush + reopen pattern across `db_buffer_journal_*` tests.

#[test]
fn apply_lane_h2_metrics_record_wakeups_and_bursts() {
    // Smoke test for the H2 apply-lane wakeup / burst counters added on
    // 2026-05-10. After at least one commit, the L2P lane must have been
    // woken at least once (the worker starts idle).
    //
    // refcount lane no longer wakes from L2pRemap commits
    // (hot-path RC was removed). `Db::incref_pba` drives
    // `commit_promotion_chunk` through `apply_op_bare`, not through the
    // per-shard rc apply lane; the RC lane wakeup assertion has been
    // dropped. The L2P lane assertions still hold.
    let (_d, db) = mk_db();
    for i in 0u64..16 {
        db.insert(0, i, v(i as u8)).unwrap();
    }
    // Wait a beat so the per-shard lane workers go back to idle on the
    // cvar. Without this, the burst we just produced hasn't been closed
    // by a wait and `burst_total` may still be zero.
    std::thread::sleep(std::time::Duration::from_millis(50));
    // One more op forces a wakeup-then-pop, which records the burst
    // that closed when the lane parked above.
    db.insert(0, 1_000, v(0)).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(50));

    let m = db.metrics_snapshot();
    assert!(
        m.l2p_apply_lane_wakeups > 0,
        "L2P lane should wake from cvar at least once: {}",
        m.l2p_apply_lane_wakeups,
    );
    assert!(
        m.l2p_apply_lane_burst_total > 0,
        "L2P burst total must include closed burst(s): {}",
        m.l2p_apply_lane_burst_total,
    );
    assert!(
        m.l2p_apply_lane_burst_max > 0,
        "L2P burst max must be set: {}",
        m.l2p_apply_lane_burst_max,
    );
    assert!(
        m.l2p_apply_lane_tasks >= m.l2p_apply_lane_burst_total,
        "tasks ({}) cannot be lower than sum of bursts ({})",
        m.l2p_apply_lane_tasks,
        m.l2p_apply_lane_burst_total,
    );
}

// -------- saturation backstop (Step 1: online-resize prerequisite) ----------

/// Shared body of the two saturation tests: `commit` lands an L2P remap +
/// a saturating promote through one of the two apply paths.
fn saturated_promote_case(l2p_buffer: bool, commit: impl Fn(crate::tx::Transaction<'_>)) {
    // A full cuckoo must never fail the commit carrying the promote (which
    // also carries the L2P remap) nor wedge recovery. With staged dedup the
    // drop happens when the checkpoint drains the slot: the promote reads as
    // present (staged) until then, is absent afterwards, and its
    // apply-time rc +1 stays — a bounded over-count (leak, the safe
    // direction; see `crate::dedup::index`).
    let dir = tempfile::TempDir::new().unwrap();
    let mut cfg = Config::new(dir.path());
    // Tiny modulus → a single 112-slot page saturates fast.
    cfg.dedup_cuckoo_buckets = 4;
    cfg.l2p_buffer_enabled = l2p_buffer;
    let db = Db::create_with_config(cfg.clone()).unwrap();

    for i in 1u64..=300 {
        db.put_dedup(h(i), dv(1)).unwrap();
    }
    db.flush().unwrap();
    let dropped_before = db.metrics_snapshot().dedup_promote_dropped_saturated;
    assert!(
        dropped_before > 0,
        "the fill must have saturated the page (drops observed at the checkpoint)",
    );

    let sat_hash = h(999_999);
    let lba: Lba = 7;
    let mut tx = db.begin();
    tx.l2p_remap(BOOTSTRAP_VOLUME_ORD, lba, v(200), None);
    tx.put_dedup(sat_hash, dv(200));
    commit(tx);
    assert_eq!(
        db.multi_get(BOOTSTRAP_VOLUME_ORD, &[lba]).unwrap()[0].map(|x| x.head_pba()),
        Some(200),
        "the co-committed L2P remap must land",
    );
    assert_eq!(
        db.get_dedup(&sat_hash).unwrap(),
        Some(dv(200)),
        "a staged promote is visible until its checkpoint drains it",
    );
    let rc_staged = db.get_refcount(200).unwrap();

    db.flush().unwrap();
    assert_eq!(db.get_dedup(&sat_hash).unwrap(), None, "dropped at the drain");
    assert!(
        db.metrics_snapshot().dedup_promote_dropped_saturated > dropped_before,
        "the dropped promote must be counted",
    );
    assert_eq!(
        db.get_refcount(200).unwrap(),
        rc_staged,
        "the drop leaves the promote's rc +1 in place (bounded over-count)",
    );

    drop(db);
    let db2 = Db::open_with_config(cfg).unwrap();
    assert_eq!(
        db2.get_dedup(&h(1)).unwrap(),
        Some(dv(1)),
        "a placed fill entry must survive flush + reopen",
    );
    assert_eq!(
        db2.get_dedup(&sat_hash).unwrap(),
        None,
        "the dropped promote stays absent across reopen",
    );
    assert_eq!(db2.get_refcount(200).unwrap(), rc_staged);
    assert_eq!(
        db2.multi_get(BOOTSTRAP_VOLUME_ORD, &[lba]).unwrap()[0].map(|x| x.head_pba()),
        Some(200),
    );
    // The reopened DB is fully usable.
    db2.put_dedup(h(1), dv(1)).unwrap();
    let mut tx2 = db2.begin();
    tx2.l2p_remap(BOOTSTRAP_VOLUME_ORD, 8, v(201), None);
    tx2.commit_staged_with_outcomes()
        .expect("staged commit after reopen must succeed");
}

#[test]
fn saturated_cuckoo_drops_promote_without_failing_commit() {
    saturated_promote_case(false, |tx| {
        tx.commit()
            .expect("commit must succeed even when the cuckoo is saturated");
    });
}

#[test]
fn saturated_promote_via_staged_commit_drops_not_errors() {
    // The onyx promote path (`tx.commit_staged_with_outcomes` →
    // `Db::stage_ops`) applies small batches through the BARE apply path
    // (`apply_op_bare` → `apply_dedup_put_with_rc`), not the lane path.
    saturated_promote_case(true, |tx| {
        tx.commit_staged_with_outcomes()
            .expect("staged commit (bare apply path) must succeed when the cuckoo is saturated");
    });
}

// -------- online modulus resize (Step 2: two-table migration) ---------

fn migrate_all(db: &Db, max_pages: usize) {
    let mut cursor = 0usize;
    let mut guard = 0;
    loop {
        let s = db.dedup_migrate_step(cursor, max_pages).unwrap();
        assert!(s.growing, "must report growing until the swap");
        cursor = s.next_page;
        guard += 1;
        assert!(guard < 100_000, "migration must terminate");
        if s.wrapped {
            break;
        }
    }
}

#[test]
fn online_resize_migrates_all_entries_and_persists_single() {
    // Full lifecycle through the public Db API: put → grow → migrate → swap,
    // with every entry visible throughout (from OLD while Growing, from NEW
    // after the swap) and across a reopen (durable Single).
    let dir = tempfile::TempDir::new().unwrap();
    let mut cfg = Config::new(dir.path());
    cfg.dedup_cuckoo_buckets = 60; // 3 data pages
    let db = Db::create_with_config(cfg.clone()).unwrap();

    for i in 1u64..=100 {
        db.put_dedup(h(i), dv((i & 0xff) as u8)).unwrap();
    }
    let check_all = |db: &Db, ctx: &str| {
        for i in 1u64..=100 {
            assert_eq!(
                db.get_dedup(&h(i)).unwrap(),
                Some(dv((i & 0xff) as u8)),
                "{ctx} i={i}"
            );
        }
    };
    check_all(&db, "pre-grow");

    // Enter Growing (4×).
    db.dedup_resize_begin(240).unwrap();
    let st = db.dedup_migration_status();
    assert!(st.growing);
    assert_eq!(st.new_bucket_count, 240);
    assert_eq!(st.old_bucket_count, 60);
    check_all(&db, "growing"); // routed to OLD (NEW starts empty)

    migrate_all(&db, 1);
    db.dedup_resize_finish().unwrap();
    let st = db.dedup_migration_status();
    assert!(!st.growing);
    assert_eq!(st.new_bucket_count, 240);
    check_all(&db, "post-swap"); // routed to NEW

    // Reopen: durable Single, every entry served by the 240-bucket table.
    db.flush().unwrap();
    drop(db);
    let db2 = Db::open_with_config(cfg).unwrap();
    assert!(!db2.dedup_migration_status().growing, "reopen is Single");
    assert_eq!(db2.dedup_migration_status().new_bucket_count, 240);
    check_all(&db2, "reopen");
}

#[test]
fn online_resize_crash_mid_migration_resumes_on_reopen() {
    // Persist a Growing manifest with a partially-migrated NEW, "crash" (drop),
    // and confirm reopen resumes via `open_growing` with no lost entries, then
    // completes the migration + swap.
    let dir = tempfile::TempDir::new().unwrap();
    let mut cfg = Config::new(dir.path());
    cfg.dedup_cuckoo_buckets = 60;
    let db = Db::create_with_config(cfg.clone()).unwrap();
    for i in 1u64..=100 {
        db.put_dedup(h(i), dv((i & 0xff) as u8)).unwrap();
    }
    db.dedup_resize_begin(240).unwrap();
    // Migrate only ONE page, persist Growing + partial NEW, then drop.
    db.dedup_migrate_step(0, 1).unwrap();
    db.flush().unwrap();
    drop(db);

    let db2 = Db::open_with_config(cfg.clone()).unwrap();
    assert!(
        db2.dedup_migration_status().growing,
        "reopen must resume the interrupted resize"
    );
    for i in 1u64..=100 {
        assert_eq!(
            db2.get_dedup(&h(i)).unwrap(),
            Some(dv((i & 0xff) as u8)),
            "resume visible i={i}"
        );
    }
    migrate_all(&db2, 2);
    db2.dedup_resize_finish().unwrap();
    assert!(!db2.dedup_migration_status().growing);
    for i in 1u64..=100 {
        assert_eq!(
            db2.get_dedup(&h(i)).unwrap(),
            Some(dv((i & 0xff) as u8)),
            "post-resume-swap i={i}"
        );
    }
}

// The "dedup_reverse" test block (round_trip / register_and_scan /
// unregister / scan_sees_entries / tx_atomically / survives_reopen) retired
// alongside the paged_reverse module + DedupReverse WAL ops (manifest v9 /
// WAL 0xB3). Onyx no longer registers reverse entries — promote-on-verified-hit
// uses old-mapping read-back instead.

// -------- batch read API --------------------------------------------
