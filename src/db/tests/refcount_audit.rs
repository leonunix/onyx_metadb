use super::*;
use tempfile::TempDir;

fn cfg(dir: &std::path::Path) -> Config {
    let mut cfg = Config::new(dir);
    cfg.l2p_buffer_enabled = true;
    cfg.rc_authoritative_reclaim = true;
    cfg
}

fn lv(pba: Pba) -> L2pValue {
    let mut v = [0u8; crate::paged::format::LEAF_VALUE_SIZE];
    v[..8].copy_from_slice(&pba.to_be_bytes());
    v[crate::paged::format::LEAF_VALUE_SIZE - 1] = 1;
    L2pValue(v)
}

fn dv_for(pba: Pba) -> DedupValue {
    let mut b = [0u8; crate::dedup_types::DEDUP_VALUE_SIZE];
    b[..8].copy_from_slice(&pba.to_be_bytes());
    DedupValue::new(b)
}

fn populate(db: &Db) {
    for lba in 0u64..20 {
        let mut tx = db.begin();
        tx.l2p_remap(0, lba, lv(500 + lba % 7), None);
        tx.commit_with_outcomes().unwrap();
    }
    for pba in 500u64..503 {
        db.put_dedup(pba.to_le_bytes(), dv_for(pba)).unwrap();
    }
}

fn skew(db: &Db, pba: Pba, delta: i64) {
    db.stage_rc_deltas(&[(pba, delta)]).unwrap();
}

#[test]
fn audit_is_clean_on_a_consistent_ledger_with_buffered_overwrites() {
    let dir = TempDir::new().unwrap();
    let db = Db::create_with_config(cfg(dir.path())).unwrap();
    populate(&db);
    db.flush().unwrap();
    // Overwrites still in the L2P buffer: the tree holds the old values.
    for lba in 0u64..10 {
        let mut tx = db.begin();
        tx.l2p_remap(0, lba, lv(900 + lba), None);
        tx.commit_with_outcomes().unwrap();
    }
    let audit = db.audit_refcounts(8).unwrap();
    assert!(audit.is_clean(), "{audit:?}");
    assert!(audit.pbas > 0);
}

#[test]
fn audit_finds_and_repair_fixes_skewed_counts_durably() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::create_with_config(cfg(dir.path())).unwrap();
        populate(&db);
        db.flush().unwrap();
        skew(&db, 500, -1); // under
        skew(&db, 501, 2); // over
        skew(&db, 777, 1); // rc without any claim
        db.flush().unwrap();
        let audit = db.audit_refcounts(8).unwrap();
        assert_eq!((audit.under, audit.over), (1, 2), "{audit:?}");

        let dry = db.repair_refcounts(true, 8).unwrap();
        assert_eq!(dry.repaired, 0);
        assert_eq!(dry.after, dry.before);
        assert!(!db.audit_refcounts(8).unwrap().is_clean(), "dry run wrote nothing");

        let repair = db.repair_refcounts(false, 8).unwrap();
        assert_eq!(repair.repaired, 3);
        assert!(repair.after.is_clean(), "{:?}", repair.after);
    }
    let db = Db::open_with_config(cfg(dir.path())).unwrap();
    let audit = db.audit_refcounts(8).unwrap();
    assert!(audit.is_clean(), "repair must be durable: {audit:?}");
    assert_eq!(db.get_refcount(777).unwrap(), 0);
}

/// Device-backed config shaped like onyx's offline audit open (no async
/// reclaim, no BFG workers): reopen loads the free list from the persisted
/// bitmap instead of scanning.
fn device_cfg(dir: &std::path::Path) -> Config {
    let mut cfg = cfg(dir);
    cfg.dedup_cuckoo_buckets = 256;
    cfg.async_reclaim_enabled = false;
    cfg.bfg_threads_enabled = false;
    cfg.lineage_gc_enabled = false;
    cfg.livelist_condense_min_segments = 0;
    cfg.l2p_writeback_enabled = false;
    cfg.reclaim_orphans_on_open = false;
    cfg
}

/// Physically free (zero or Free-stamped) pages missing from the free list:
/// reclaimed after the last bitmap publish and never handed out again.
fn free_but_off_list(db: &Db) -> Vec<PageId> {
    let reserve: std::collections::HashSet<PageId> =
        crate::manifest::free_list_reserve_pids_all_slots(&db.page_store)
            .into_iter()
            .collect();
    let (high_water, _) = db.page_store.snapshot_free_bitmap_and_high_water();
    let mut lost = Vec::new();
    for pid in FIRST_DATA_PAGE..high_water {
        if reserve.contains(&pid) || db.page_store.is_on_free_list(pid) {
            continue;
        }
        let raw = db.page_store.read_page_unchecked(pid).unwrap();
        if raw.bytes().iter().all(|b| *b == 0)
            || matches!(raw.header(), Ok(h) if h.page_type == crate::page::PageType::Free)
        {
            lost.push(pid);
        }
    }
    lost
}

/// Pages the reopened store can never hand out again: unreachable from the
/// manifest (verify's orphans) or [`free_but_off_list`].
pub(super) fn unallocatable_pages(db: &Db) -> Vec<PageId> {
    let report = db
        .verify(crate::verify::VerifyOptions::default())
        .unwrap();
    assert!(report.is_clean(), "{:?}", report.issues);
    let mut lost = report.orphan_pages;
    lost.extend(free_but_off_list(db));
    lost
}

fn open_device(
    cfg: Config,
    page_device: &Arc<crate::page_store::MemDevice>,
    journal_device: &Arc<crate::lifecycle_log::MemJournalDevice>,
) -> Arc<Db> {
    Db::open_on_device_with_faults(
        cfg,
        FaultController::disabled(),
        page_device.clone(),
        journal_device.clone(),
    )
    .unwrap()
}

fn create_device(
    page_device: &Arc<crate::page_store::MemDevice>,
    journal_device: &Arc<crate::lifecycle_log::MemJournalDevice>,
    dir: &std::path::Path,
) -> Arc<Db> {
    Db::create_on_device_with_faults(
        device_cfg(dir),
        FaultController::disabled(),
        page_device.clone(),
        journal_device.clone(),
    )
    .unwrap()
}

/// Repair COW-rewrites the touched refcount pages and frees the superseded
/// ones after its publish; the persisted bitmap already lists them, so an
/// offline caller that exits without the terminal drain leaks nothing.
#[test]
fn repair_leaks_no_pages_with_or_without_the_terminal_drain() {
    for drain in [false, true] {
        let dir = TempDir::new().unwrap();
        let page_device = Arc::new(crate::page_store::MemDevice::new(16_384));
        let journal_device = Arc::new(crate::lifecycle_log::MemJournalDevice::new(512));
        {
            let db = create_device(&page_device, &journal_device, dir.path());
            populate(&db);
            db.flush().unwrap();
            skew(&db, 500, -1);
            skew(&db, 777, 1);
            db.flush().unwrap();
            db.drain_deferred_reclaim_durable().unwrap();
        }
        let db = open_device(device_cfg(dir.path()), &page_device, &journal_device);
        assert!(unallocatable_pages(&db).is_empty(), "baseline leaks");
        let repair = db.repair_refcounts(false, 8).unwrap();
        assert_eq!(repair.repaired, 2);
        if drain {
            db.drain_deferred_reclaim_durable().unwrap();
        }
        drop(db);

        let db = open_device(device_cfg(dir.path()), &page_device, &journal_device);
        assert!(db.audit_refcounts(8).unwrap().is_clean());
        let lost = unallocatable_pages(&db);
        assert!(lost.is_empty(), "drain={drain}: repair leaked {lost:?}");
    }
}

/// A crash right after a publish loses neither the pages it superseded nor
/// those still awaiting reclaim (an epoch pin holds them deferred, never
/// Free-stamped): the published bitmap lists both. Before it did, each crash
/// leaked the whole deferred backlog plus the last checkpoint's superseded set.
#[test]
fn crash_after_publish_leaks_no_superseded_or_deferred_page() {
    let dir = TempDir::new().unwrap();
    let page_device = Arc::new(crate::page_store::MemDevice::new(16_384));
    let journal_device = Arc::new(crate::lifecycle_log::MemJournalDevice::new(512));
    {
        let db = create_device(&page_device, &journal_device, dir.path());
        populate(&db);
        db.flush().unwrap();
        db.drain_deferred_reclaim_durable().unwrap();
    }
    {
        let db = open_device(device_cfg(dir.path()), &page_device, &journal_device);
        // L2P COW + refcount COW + a dedup checkpoint, published twice; the
        // second publish runs under a reader pin, so its post-publish frees
        // stay deferred.
        for round in 0u64..2 {
            for lba in 0u64..20 {
                let mut tx = db.begin();
                tx.l2p_remap(0, lba, lv(600 + round * 50 + lba % 5), None);
                tx.commit_with_outcomes().unwrap();
            }
            db.put_dedup((900 + round).to_le_bytes(), dv_for(600 + round * 50))
                .unwrap();
            if round == 0 {
                db.flush().unwrap();
            } else {
                let pin = db.page_store.epoch().pin();
                db.flush().unwrap();
                assert!(db.page_store.deferred_free_len() > 0, "nothing held deferred");
                drop(pin);
            }
        }
        // Crash: no terminal drain, no further publish.
    }
    let db = open_device(device_cfg(dir.path()), &page_device, &journal_device);
    assert!(db.audit_refcounts(8).unwrap().is_clean());
    let lost = unallocatable_pages(&db);
    assert!(lost.is_empty(), "crash leaked {lost:?}");
}

/// Pages a tree allocates between a checkpoint's sample and its manifest —
/// fresh allocation batches for COWs of the NEXT generation, never referenced
/// by this one — are recorded free in its bitmap: a crash right after that
/// publish leaks none of them. The flush is held between its page IO and its
/// manifest while a writer COWs enough leaves to take new batches.
#[test]
fn crash_after_publish_leaks_no_batch_taken_mid_checkpoint() {
    use crate::testing::faults::{FaultAction, FaultPoint};
    let dir = TempDir::new().unwrap();
    let page_device = Arc::new(crate::page_store::MemDevice::new(16_384));
    let journal_device = Arc::new(crate::lifecycle_log::MemJournalDevice::new(512));
    let mut cfg = device_cfg(dir.path());
    cfg.shards_per_partition = 1;
    // Remaps COW the tree at apply time (no L2P buffer to defer them into the
    // checkpoint's fold), like the box's background prefold does.
    cfg.l2p_buffer_enabled = false;
    {
        let db = Db::create_on_device_with_faults(
            cfg.clone(),
            FaultController::disabled(),
            page_device.clone(),
            journal_device.clone(),
        )
        .unwrap();
        // One mapping per leaf, so every later overwrite COWs a whole leaf.
        for i in 0u64..600 {
            let mut tx = db.begin();
            tx.l2p_remap(0, i * 512, lv(10_000 + i), None);
            tx.commit_with_outcomes().unwrap();
        }
        db.flush().unwrap();
        db.drain_deferred_reclaim_durable().unwrap();
    }
    {
        let faults = FaultController::new();
        let db = Db::open_on_device_with_faults(
            cfg.clone(),
            faults.clone(),
            page_device.clone(),
            journal_device.clone(),
        )
        .unwrap();
        for i in 0u64..600 {
            let mut tx = db.begin();
            tx.l2p_remap(0, i * 512, lv(20_000 + i), None);
            tx.commit_with_outcomes().unwrap();
        }
        let point = FaultPoint::DeadListPostSegWriteBeforeManifest;
        faults.install(point, 1, FaultAction::Block);
        let flusher = {
            let db = db.clone();
            std::thread::spawn(move || db.flush())
        };
        while faults.hits(point) == 0 {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        // Sampled; held before its manifest. COW every leaf again.
        for i in 0u64..600 {
            let mut tx = db.begin();
            tx.l2p_remap(0, i * 512, lv(30_000 + i), None);
            tx.commit_with_outcomes().unwrap();
        }
        faults.release_block(point);
        flusher.join().unwrap().unwrap();
        // Crash: no further publish, no terminal drain.
    }
    let db = open_device(cfg, &page_device, &journal_device);
    let lost = unallocatable_pages(&db);
    assert!(lost.is_empty(), "crash leaked {} pages: {lost:?}", lost.len());
}

/// The recovery commit of an open frees what it supersedes only after it is
/// durable — here the condense-on-open of accumulated delta-run segments (the
/// folded base's old pages, the segment pages). Its bitmap lists them, so an
/// offline tool that exits right after the open (or a crash before the first
/// checkpoint) leaks none of them.
#[test]
fn exiting_right_after_a_condense_on_open_leaks_nothing() {
    let dir = TempDir::new().unwrap();
    let page_device = Arc::new(crate::page_store::MemDevice::new(16_384));
    let journal_device = Arc::new(crate::lifecycle_log::MemJournalDevice::new(512));
    let mut cfg = device_cfg(dir.path());
    cfg.bfg_threads_enabled = true;
    cfg.rc_checkpoint_streaming_enabled = true;
    cfg.rc_delta_run_persist_enabled = true;
    cfg.rc_condense_interval_cycles = 1_000_000;
    {
        let db = Db::create_on_device_with_faults(
            cfg.clone(),
            FaultController::disabled(),
            page_device.clone(),
            journal_device.clone(),
        )
        .unwrap();
        // Each flush appends a segment; nothing condenses before the crash.
        for round in 0u64..4 {
            for i in 0u64..300 {
                let mut tx = db.begin();
                tx.l2p_remap(0, i, lv(40_000 + i * 400 + round), None);
                tx.commit_with_outcomes().unwrap();
            }
            db.flush().unwrap();
        }
        assert!(db.manifest().refcount_delta_run_heads.iter().any(|&h| h != crate::types::NULL_PAGE));
    }
    // Condense-on-open, then exit at once.
    drop(open_device(cfg.clone(), &page_device, &journal_device));
    let db = open_device(cfg, &page_device, &journal_device);
    assert!(db.audit_refcounts(8).unwrap().is_clean());
    let lost = unallocatable_pages(&db);
    assert!(lost.is_empty(), "open leaked {} pages: {lost:?}", lost.len());
}

fn orphans(db: &Db) -> usize {
    let report = db.verify(crate::verify::VerifyOptions::default()).unwrap();
    assert!(report.is_clean(), "{:?}", report.issues);
    report.orphan_pages.len()
}

/// The offline rebuild returns pages the bitmap lost — `device_free_list_scan_on_open`
/// one that an older version freed and Free-stamped after the last publish, then a
/// crash, or never wrote, `reclaim_orphans_on_open` one that nothing on disk says is free
/// — and the recovered list survives a normal reopen.
#[test]
fn offline_rebuild_recovers_pages_the_bitmap_lost() {
    let dir = TempDir::new().unwrap();
    let page_device = Arc::new(crate::page_store::MemDevice::new(16_384));
    let journal_device = Arc::new(crate::lifecycle_log::MemJournalDevice::new(512));
    let (lost_pid, orphan) = {
        let db = create_device(&page_device, &journal_device, dir.path());
        populate(&db);
        let pid = db.page_store.allocate().unwrap();
        let orphan = db.page_store.allocate().unwrap();
        db.page_store.allocate_batch(5).unwrap();
        let mut page = crate::page::Page::new(crate::page::PageHeader::new(
            crate::page::PageType::PagedLeaf,
            1,
        ));
        page.seal();
        db.page_store.write_page(pid, &page).unwrap();
        db.page_store.write_page(orphan, &page).unwrap();
        db.flush().unwrap();
        db.drain_deferred_reclaim_durable().unwrap();
        // After the last publish: Free-stamped, never persisted.
        let mut stamp = crate::page::Page::new(crate::page::PageHeader::new(
            crate::page::PageType::Free,
            1,
        ));
        stamp.seal();
        db.page_store.write_page(pid, &stamp).unwrap();
        (pid, orphan)
    };
    {
        let db = open_device(device_cfg(dir.path()), &page_device, &journal_device);
        assert!(free_but_off_list(&db).contains(&lost_pid), "self-proof");
        assert!(!db.page_store.is_on_free_list(orphan), "self-proof");
        assert_eq!(orphans(&db), 7, "self-proof");
    }

    let mut scan_cfg = device_cfg(dir.path());
    scan_cfg.device_free_list_scan_on_open = true;
    scan_cfg.reclaim_orphans_on_open = true;
    {
        let db = open_device(scan_cfg, &page_device, &journal_device);
        assert!(free_but_off_list(&db).is_empty());
        assert!(db.page_store.is_on_free_list(lost_pid));
        assert!(db.page_store.is_on_free_list(orphan));
        assert!(db.audit_refcounts(8).unwrap().is_clean());
        db.flush().unwrap();
        db.drain_deferred_reclaim_durable().unwrap();
    }
    let db = open_device(device_cfg(dir.path()), &page_device, &journal_device);
    assert!(free_but_off_list(&db).is_empty(), "the rebuilt list must persist");
    assert_eq!(orphans(&db), 0);
    assert!(db.page_store.is_on_free_list(orphan));
    assert!(unallocatable_pages(&db).is_empty());
    assert!(db.audit_refcounts(8).unwrap().is_clean());
}

/// A device that is full of pages the bitmap lost cannot even finish its own
/// recovery, which condenses. The offline rebuild finds them before that.
#[test]
fn offline_rebuild_opens_a_device_full_of_lost_pages() {
    const PAGES: u64 = 32_768;
    const LBAS: u64 = 8000;
    // Every block has a refcount page of its own.
    let block = |lba: u64, round: u64| lv(40_000 + lba * crate::refcount::GROUP_PBAS as u64 + round);
    let dir = TempDir::new().unwrap();
    let page_device = Arc::new(crate::page_store::MemDevice::new(PAGES));
    let journal_device = Arc::new(crate::lifecycle_log::MemJournalDevice::new(512));
    let mut cfg = device_cfg(dir.path());
    cfg.bfg_threads_enabled = true;
    cfg.rc_checkpoint_streaming_enabled = true;
    cfg.rc_delta_run_persist_enabled = true;
    cfg.rc_condense_interval_cycles = 1_000_000;
    let open = |cfg: &Config| {
        Db::open_on_device_with_faults(
            cfg.clone(),
            FaultController::disabled(),
            page_device.clone(),
            journal_device.clone(),
        )
    };
    let lost = {
        let db = Db::create_on_device_with_faults(
            cfg.clone(),
            FaultController::disabled(),
            page_device.clone(),
            journal_device.clone(),
        )
        .unwrap();
        let write = |round: u64| {
            for i in 0..LBAS {
                let mut tx = db.begin();
                tx.l2p_remap(0, i, block(i, round), None);
                tx.commit_with_outcomes().unwrap();
            }
            db.flush().unwrap();
        };
        write(0);
        // Lost: taken, and in no list when this is published. The last flush
        // finds a few pages, the condense of the open needs one for each block.
        let left = PAGES - db.page_store.high_water() + db.page_store.free_list_len() as u64;
        let lost = db.page_store.allocate_batch(left as usize - 2500).unwrap();
        let mut page = crate::page::Page::new(crate::page::PageHeader::new(
            crate::page::PageType::PagedLeaf,
            1,
        ));
        page.seal();
        for &pid in &lost {
            db.page_store.write_page(pid, &page).unwrap();
        }
        write(1);
        lost.len()
    };
    let error = open(&cfg).err().expect("it has no room to condense in");
    assert!(matches!(error, MetaDbError::CapacityExhausted { .. }), "{error:?}");

    let mut offline = cfg.clone();
    offline.device_free_list_scan_on_open = true;
    offline.reclaim_orphans_on_open = true;
    {
        let db = open(&offline).unwrap();
        db.flush().unwrap();
        db.drain_deferred_reclaim_durable().unwrap();
    }
    let db = open(&cfg).unwrap();
    // Those at the end were given up instead of listed.
    let unused = PAGES - db.page_store.high_water() + db.page_store.free_list_len() as u64;
    assert!(unused > lost as u64 / 2, "{unused} of {lost}");
    assert!(db.audit_refcounts(8).unwrap().is_clean());
    assert!(unallocatable_pages(&db).is_empty());
    for lba in 0..LBAS {
        assert_eq!(db.get(0, lba).unwrap(), Some(block(lba, 1)));
    }
}

/// A page that was reserved and never written holds what the disk had there
/// before metadb came. Once it is free that is nobody's business.
#[test]
fn verify_does_not_mind_old_data_in_free_pages() {
    let dir = TempDir::new().unwrap();
    let page_device = Arc::new(crate::page_store::MemDevice::new(16_384));
    let journal_device = Arc::new(crate::lifecycle_log::MemJournalDevice::new(512));
    let mut old = crate::page::Page::zeroed();
    old.bytes_mut().fill(0xa5);
    for pid in 0..16_384 {
        let lane = crate::page_store::IoLaneClass::L2p;
        crate::page_store::PageDevice::write_page(&*page_device, pid, &old, lane).unwrap();
    }
    {
        let db = create_device(&page_device, &journal_device, dir.path());
        populate(&db);
        let reserved = db.page_store.allocate_batch(64).unwrap();
        db.flush().unwrap();
        db.page_store.free_many(&reserved, 1).unwrap();
        db.drain_deferred_reclaim_durable().unwrap();
    }
    let db = open_device(device_cfg(dir.path()), &page_device, &journal_device);
    let report = db.verify(crate::verify::VerifyOptions::default()).unwrap();
    assert!(report.free_pages >= 64);
    assert!(report.is_clean(), "{:?}", report.issues);
    assert!(report.orphan_pages.is_empty());
}

/// Counts a byte cannot hold, mappings of a block no refcount page covers, and
/// buffered deletes and overwrites, all exact.
#[test]
fn audit_counts_past_a_byte_and_past_the_refcount_pages() {
    let dir = TempDir::new().unwrap();
    let db = Db::create_with_config(cfg(dir.path())).unwrap();
    let map = |range: std::ops::Range<Lba>, pba: Option<Pba>| {
        let mut tx = db.begin();
        for lba in range {
            match pba {
                Some(pba) => tx.l2p_remap(0, lba, lv(pba), None),
                None => tx.delete(0, lba),
            };
        }
        tx.commit_with_outcomes().unwrap();
    };
    map(0..700, Some(1000));
    map(700..1000, Some(3_000_000));
    db.flush().unwrap();
    assert!(db.audit_refcounts(8).unwrap().is_clean());

    // Still in the buffers: 1000 keeps 600 mappings, 3,000,000 none.
    map(600..700, Some(2000));
    map(700..1000, None);
    let audit = db.audit_refcounts(8).unwrap();
    assert!(audit.is_clean(), "{audit:?}");
    assert_eq!(audit.pbas, 2);

    db.flush().unwrap();
    skew(&db, 1000, -400);
    skew(&db, 2000, 400);
    let audit = db.audit_refcounts(8).unwrap();
    assert_eq!((audit.under, audit.over), (1, 1));
    assert_eq!(audit.samples, [(1000, 200, 600), (2000, 500, 100)]);
    assert_eq!(db.repair_refcounts(false, 8).unwrap().repaired, 2);
    assert!(db.audit_refcounts(8).unwrap().is_clean());
}

/// What only a snapshot or a clone holds counts too, and a repair does not know how much.
#[test]
fn audit_finds_what_is_free_but_held_by_a_snapshot_or_a_clone() {
    let dir = TempDir::new().unwrap();
    let db = Db::create_with_config(cfg(dir.path())).unwrap();
    let write = |vol, lba, pba| {
        let mut tx = db.begin();
        tx.l2p_remap(vol, lba, lv(pba), None);
        tx.commit_with_outcomes().unwrap();
    };
    populate(&db);
    let snapshot = db.take_snapshot(0).unwrap();
    let clone = db.clone_volume(snapshot).unwrap();
    // Block 506 is left to the snapshot, 700 is the volume's, 800 the clone's.
    for lba in [6, 13] {
        write(0, lba, 700);
    }
    write(clone, 0, 800);
    for flushed in [false, true] {
        if flushed {
            db.flush().unwrap();
        }
        let audit = db.audit_refcounts(8).unwrap();
        assert!(audit.has_snapshots && audit.is_clean(), "{audit:?}");
        assert!(audit.samples.is_empty(), "{audit:?}");
        for pba in [506, 700, 800, 501] {
            let count = i64::from(db.get_refcount(pba).unwrap());
            assert!(count > 0, "{pba}");
            // One less is too little only where all of the claims are known.
            let lost = if pba == 700 { 1 } else { count };
            skew(&db, pba, -lost);
            let audit = db.audit_refcounts(8).unwrap();
            assert_eq!(audit.under, 1, "{pba}: {audit:?}");
            assert_eq!(audit.samples[0].0, pba, "{audit:?}");
            assert!(db.repair_refcounts(false, 8).is_err());
            assert_eq!(db.repair_refcounts(true, 8).unwrap().before.under, 1);
            skew(&db, pba, lost);
        }
    }
    assert!(db.audit_refcounts(8).unwrap().is_clean());
}
