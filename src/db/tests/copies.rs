//! A device with two copies of everything, of which one is damaged: nothing is
//! lost and nothing fails, and afterwards both are good again. Damage to both is
//! an error, never something else than what was written.

use std::collections::{BTreeMap, BTreeSet};

use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

use super::lifecycle_commit::{lv, remap};
use super::*;
use crate::lifecycle_log::JournalDevice;
use crate::manifest::ManifestStore;
use crate::page::{OFF_FLAGS, PageType};
use crate::page_store::{BlockPageDevice, PageCheck, PageDevice};
use crate::testing::two_copies::{Damage, TwoCopies};
use crate::types::{MANIFEST_PAGE_A, MANIFEST_PAGE_B};

const JOURNAL_BLOCKS: usize = 64;
const PAGES: usize = 6 * 1024;
const DEDUP: u64 = 64;

/// Everything that is in a database.
#[derive(Clone, Debug, Default, PartialEq)]
struct Content {
    volumes: BTreeMap<VolumeOrdinal, BTreeMap<Lba, L2pValue>>,
    snapshots: BTreeMap<SnapshotId, BTreeMap<Lba, L2pValue>>,
    dedup: BTreeMap<u64, DedupValue>,
}

impl Content {
    fn read(db: &Db) -> Result<Self> {
        let mut content = Self::default();
        for vol in db.volumes() {
            content.volumes.insert(vol, db.range_current(vol, ..)?.collect::<Result<_>>()?);
        }
        for snapshot in db.snapshots() {
            // None if it is being dropped.
            if let Some(view) = db.snapshot_view(snapshot.id) {
                content.snapshots.insert(snapshot.id, view.range(..)?.collect::<Result<_>>()?);
            }
        }
        for n in 0..DEDUP {
            if let Some(value) = db.get_dedup(&h(n))? {
                content.dedup.insert(n, value);
            }
        }
        Ok(content)
    }

    /// What is different, for the message of a test that fails.
    fn differs_from(&self, others: &[Self]) -> String {
        fn maps<K: Ord + Copy + std::fmt::Debug, V: PartialEq>(
            name: &str,
            here: &BTreeMap<K, V>,
            there: &BTreeMap<K, V>,
        ) -> Vec<String> {
            let keys: BTreeSet<K> = here.keys().chain(there.keys()).copied().collect();
            let differs = |key: &K| here.get(key) != there.get(key);
            let say = |key: K| match (here.contains_key(&key), there.contains_key(&key)) {
                (true, true) => format!("{name} {key:?} is another"),
                (true, false) => format!("{name} {key:?} should not be there"),
                (false, _) => format!("{name} {key:?} is missing"),
            };
            keys.into_iter().filter(differs).map(say).collect()
        }
        let with = |other: &Self| {
            let mut all = maps("volume", &self.volumes, &other.volumes);
            all.extend(maps("snapshot", &self.snapshots, &other.snapshots));
            all.extend(maps("dedup", &self.dedup, &other.dedup));
            for (vol, here) in &self.volumes {
                let there = other.volumes.get(vol).filter(|there| *there != here);
                all.extend(there.into_iter().flat_map(|there| maps(&format!("{vol}:"), here, there)));
            }
            let n = all.len();
            all.truncate(40);
            format!("{n} differences: {all:?}")
        };
        others.iter().map(with).collect::<Vec<_>>().join("\n")
    }
}

struct Setup {
    cfg: Config,
    faults: Arc<FaultController>,
    _dir: TempDir,
}

impl Setup {
    /// As in production: BFG threads, L2P buffer, saved refcount segments.
    fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.shards_per_partition = 2;
        cfg.dedup_cuckoo_buckets = 256;
        cfg.async_reclaim_enabled = false;
        cfg.lineage_gc_enabled = false;
        cfg.livelist_condense_min_segments = 0;
        cfg.l2p_buffer_enabled = true;
        cfg.rc_authoritative_reclaim = true;
        cfg.bfg_threads_enabled = true;
        cfg.rc_delta_run_persist_enabled = true;
        cfg.rc_condense_interval_cycles = 3;
        cfg.bfg_timeout_ms = 600_000;
        Self {
            cfg,
            faults: FaultController::disabled(),
            _dir: dir,
        }
    }

    fn device(seed: u64) -> Arc<TwoCopies> {
        TwoCopies::new(JOURNAL_BLOCKS + PAGES, seed)
    }

    fn create(&self, device: &Arc<TwoCopies>) -> Arc<Db> {
        let (pages, journal) = windows(device);
        Db::create_on_device_with_faults(self.cfg.clone(), self.faults.clone(), pages, journal)
            .unwrap()
    }

    fn try_open(&self, device: &Arc<TwoCopies>) -> Result<Arc<Db>> {
        let (pages, journal) = windows(device);
        Db::open_on_device_with_faults(self.cfg.clone(), self.faults.clone(), pages, journal)
    }

    fn open(&self, device: &Arc<TwoCopies>) -> Arc<Db> {
        self.try_open(device).unwrap()
    }
}

fn windows(device: &Arc<TwoCopies>) -> (Arc<dyn PageDevice>, Arc<dyn JournalDevice>) {
    let pages = BlockPageDevice::new(device.window(JOURNAL_BLOCKS, PAGES)).unwrap();
    (Arc::new(pages), device.window(0, JOURNAL_BLOCKS))
}

/// Where a page is on the whole device.
fn block_of(page_id: PageId) -> usize {
    JOURNAL_BLOCKS + page_id as usize
}

fn block_page(block: usize) -> PageId {
    (block - JOURNAL_BLOCKS) as PageId
}

fn check_all(db: &Db) -> PageCheck {
    let mut total = PageCheck::default();
    let mut from = 0;
    loop {
        let check = db.check_pages(from, 100).unwrap();
        total.checked += check.checked;
        total.repaired += check.repaired;
        total.unwritten += check.unwritten;
        total.bad.extend(check.bad);
        total.bad_journal_records.extend(check.bad_journal_records);
        match check.next {
            Some(next) => from = next,
            None => return total,
        }
    }
}

fn is_clean(check: &PageCheck) -> bool {
    check.bad.is_empty() && check.bad_journal_records.is_empty()
}

/// The pages that the newest manifest needs, by type, without those that have
/// nothing in them or only have a place reserved.
fn pages_in_use(db: &Db, device: &TwoCopies) -> BTreeMap<PageId, PageType> {
    let loaded = ManifestStore::load_latest(&db.page_store).unwrap().unwrap().manifest;
    let bitmap =
        crate::manifest::catalog::read_free_list_run(&db.page_store, loaded.free_list_head)
            .unwrap();
    let free: BTreeSet<PageId> =
        crate::manifest::catalog::decode_free_list_bitmap(&bitmap, loaded.page_high_water)
            .into_iter()
            .chain(crate::manifest::free_list_reserve_pids_all_slots(&db.page_store))
            .collect();
    (MANIFEST_PAGE_A..loaded.page_high_water)
        .filter(|page_id| !free.contains(page_id))
        .filter_map(|page_id| {
            let bytes = device.block(0, block_of(page_id));
            let page = crate::page::Page::from_raw_bytes(bytes.try_into().unwrap());
            Some((page_id, page.header().ok()?.page_type))
        })
        .collect()
}

/// Every type of page there is, the last manifest published, and a lifecycle
/// record behind that.
fn fill(db: &Db) {
    let base = db.create_volume().unwrap();
    for round in 0..4u64 {
        for i in 0..40 {
            remap(db, base, i * 7 + round, 100 + round * 1000 + i);
            remap(db, 0, i * 600, 200 + round * 1000 + i);
        }
        for n in round * 8..round * 8 + 16 {
            db.put_dedup(h(n), dv((n + round) as u8 + 1)).unwrap();
        }
        db.flush().unwrap();
        if round == 1 {
            let snapshot = db.take_snapshot(base).unwrap();
            let clone = db.clone_volume(snapshot).unwrap();
            db.flush().unwrap();
            for i in 0..40 {
                remap(db, clone, i * 7, 50_000 + i);
            }
        }
        if round == 2 {
            for i in 0..40 {
                remap(db, db.volumes()[2], i * 7, 60_000 + i);
            }
        }
    }
    // Refcount segments that are not folded yet.
    for round in 0..2 {
        remap(db, base, 3, 70_000 + round);
        db.flush().unwrap();
    }
    db.range_delete(base, 0, 3).unwrap();
}

fn filled(setup: &Setup) -> (Arc<TwoCopies>, Content, BTreeMap<PageId, PageType>) {
    let device = Setup::device(1);
    let db = setup.create(&device);
    fill(&db);
    let content = Content::read(&db).unwrap();
    let pages = pages_in_use(&db, &device);
    drop(db);
    let device = device.crash();
    let types: BTreeSet<u8> = pages.values().map(|&t| t as u8).collect();
    let expected = [
        PageType::Manifest,
        PageType::SnapshotRoots,
        PageType::PagedLeaf,
        PageType::PagedIndex,
        PageType::RefcountArray,
        PageType::CuckooData,
        PageType::DeadListSegment,
        PageType::LiveListSegment,
        PageType::ManifestCatalog,
        PageType::RefcountDeltaRun,
        PageType::RefcountSegmentDir,
        PageType::PageMap,
    ];
    assert_eq!(types, expected.iter().map(|&t| t as u8).collect(), "{pages:?}");
    (device, content, pages)
}

const DAMAGES: [Damage; 4] = [
    Damage::Bit,
    Damage::Garbage,
    Damage::Zeros,
    // Of a page that is certainly in use.
    Damage::Other(JOURNAL_BLOCKS + MANIFEST_PAGE_A as usize),
];

#[test]
fn one_damaged_copy_of_every_page_and_record_costs_nothing() {
    let setup = Setup::new();
    let (device, content, pages) = filled(&setup);
    for round in 0..8 {
        let device = device.fork();
        let mut rng = ChaCha8Rng::seed_from_u64(round);
        for (i, &page_id) in pages.keys().enumerate() {
            let copy = match round {
                0 | 1 => round as usize,
                _ => rng.gen_range(0..2),
            };
            let mut damage = DAMAGES[(i + round as usize) % DAMAGES.len()];
            if damage == Damage::Other(block_of(page_id)) {
                damage = Damage::Zeros;
            }
            device.damage(copy, block_of(page_id), damage);
        }
        device.damage(rng.gen_range(0..2), 0, Damage::Garbage);
        let db = setup.open(&device);
        assert_eq!(Content::read(&db).unwrap(), content);
        let check = check_all(&db);
        assert!(is_clean(&check), "{check:?}");
        assert_eq!(db.meta_pages_bad(), 0);
        assert!(db.meta_pages_repaired() >= pages.len() as u64 / 2);
        let report = db.verify(Default::default()).unwrap();
        assert!(report.is_clean(), "{:?}", report.issues);
        assert_same(&db, &device);
        // And nothing is left to do.
        let check = check_all(&db);
        assert!(is_clean(&check) && check.repaired == 0, "{check:?}");
        // It goes on, and also the next start has all of it.
        fill(&db);
        let content = Content::read(&db).unwrap();
        drop(db);
        assert_eq!(Content::read(&setup.open(&device.crash())).unwrap(), content);
    }
}

/// Every page by itself, both copies: an error or the right content.
#[test]
fn two_damaged_copies_are_an_error_and_never_wrong_data() {
    let setup = Setup::new();
    let (device, content, pages) = filled(&setup);
    let mut failed = BTreeSet::new();
    for (i, (&page_id, &page_type)) in pages.iter().enumerate() {
        let device = device.fork();
        for copy in 0..2 {
            let damage = [Damage::Bit, Damage::Garbage][(i + copy) % 2];
            device.damage(copy, block_of(page_id), damage);
        }
        let db = match setup.try_open(&device) {
            Ok(db) => db,
            Err(error) => {
                assert!(error.is_fatal(), "page {page_id} {page_type:?}: {error}");
                failed.insert(page_type as u8);
                continue;
            }
        };
        match Content::read(&db) {
            Ok(read) => assert_eq!(read, content, "page {page_id} {page_type:?}"),
            Err(error) => {
                assert!(error.is_fatal(), "page {page_id} {page_type:?}: {error}");
                failed.insert(page_type as u8);
            }
        }
    }
    for page_type in [PageType::PagedLeaf, PageType::CuckooData, PageType::PageMap] {
        assert!(failed.contains(&(page_type as u8)), "{page_type:?}");
    }
}

/// While the database is open, so that the start has not looked at it.
#[test]
fn a_check_finds_what_is_damaged_in_both_copies() {
    let setup = Setup::new();
    let (device, _, _) = filled(&setup);
    let db = setup.open(&device);
    db.flush().unwrap();
    let pages = pages_in_use(&db, &device);
    let leaf = *pages.iter().find(|(_, t)| **t == PageType::PagedLeaf).unwrap().0;
    assert!(is_clean(&check_all(&db)));
    let good = device.block(0, block_of(leaf));
    device.damage(0, block_of(leaf), Damage::Bit);
    device.damage(1, block_of(leaf), Damage::Garbage);
    let check = check_all(&db);
    assert_eq!(check.bad, [leaf]);
    assert_eq!(db.meta_pages_bad(), 1);
    // Bad pages do not count again, and no more once they are good.
    assert_eq!(check_all(&db).bad, [leaf]);
    assert_eq!(db.meta_pages_bad(), 1);
    device.put(1, block_of(leaf), &good);
    let check = check_all(&db);
    assert!(is_clean(&check) && check.repaired == 1, "{check:?}");
    assert_eq!(db.meta_pages_bad(), 0);
}

/// Writes that one disk lost: both copies are whole, only a comparison finds it.
#[test]
fn a_check_brings_a_copy_up_to_date() {
    let setup = Setup::new();
    let (device, _, _) = filled(&setup);
    let db = setup.open(&device);
    let all = JOURNAL_BLOCKS..JOURNAL_BLOCKS + db.high_water() as usize;
    let before: Vec<Vec<u8>> = all.clone().map(|block| device.block(1, block)).collect();
    fill(&db);
    db.flush().unwrap();
    let content = Content::read(&db).unwrap();
    let mut stale = BTreeSet::new();
    let pages = pages_in_use(&db, &device);
    for (block, before) in all.zip(before) {
        let page_id = (block - JOURNAL_BLOCKS) as PageId;
        if pages.contains_key(&page_id) && before != device.block(0, block) {
            device.put(1, block, &before);
            stale.insert(page_id);
        }
    }
    let kinds: BTreeSet<u8> = stale.iter().map(|page_id| pages[page_id] as u8).collect();
    assert!(kinds.len() >= 6, "{kinds:?}");
    let good: Vec<Vec<u8>> = stale.iter().map(|&page_id| device.block(0, block_of(page_id))).collect();
    let check = check_all(&db);
    assert!(is_clean(&check), "{check:?}");
    assert_eq!(check.repaired, stale.len() as u64);
    for (&page_id, good) in stale.iter().zip(good) {
        assert_eq!(device.block(1, block_of(page_id)), good, "page {page_id}");
        assert!(device.is_same(block_of(page_id)));
    }
    // No crash brings the old ones back.
    let after = device.crash();
    assert!(stale.iter().all(|&page_id| after.is_same(block_of(page_id))));
    drop(db);
    assert_eq!(Content::read(&setup.open(&after)).unwrap(), content);
}

/// The place where the write should have gone, and the one where it went.
#[test]
fn a_page_that_went_astray_is_not_taken_for_the_right_one() {
    let setup = Setup::new();
    let (device, content, pages) = filled(&setup);
    let leaves: Vec<PageId> = pages
        .iter()
        .filter(|(_, t)| **t == PageType::PagedLeaf)
        .map(|(&page_id, _)| page_id)
        .collect();
    assert!(leaves.len() >= 4);
    for pair in leaves.windows(2) {
        let one = device.fork();
        one.damage(0, block_of(pair[1]), Damage::Other(block_of(pair[0])));
        let db = setup.open(&one);
        assert_eq!(Content::read(&db).unwrap(), content);
        assert!(is_clean(&check_all(&db)));
        assert_same(&db, &one);
        // In both copies there is nothing left, which must not go unnoticed.
        let both = device.fork();
        for copy in 0..2 {
            both.damage(copy, block_of(pair[1]), Damage::Other(block_of(pair[0])));
        }
        let error = match setup.try_open(&both) {
            Ok(db) => Content::read(&db).unwrap_err(),
            Err(error) => error,
        };
        assert!(error.to_string().contains("written for another place"), "{error}");
    }
}

fn assert_same(db: &Db, device: &TwoCopies) {
    for (page_id, page_type) in pages_in_use(db, device) {
        assert!(device.is_same(block_of(page_id)), "page {page_id} {page_type:?}");
    }
}

/// The slot with the newest manifest and its number.
fn newest_slot(device: &TwoCopies) -> (PageId, u64) {
    let sequence = |slot: PageId| {
        let page = device.block(0, block_of(slot)).try_into().unwrap();
        crate::page::Page::from_raw_bytes(page).generation()
    };
    let slots = [MANIFEST_PAGE_A, MANIFEST_PAGE_B].map(|slot| (slot, sequence(slot)));
    slots.into_iter().max_by_key(|&(_, sequence)| sequence).unwrap()
}

#[test]
fn the_newest_manifest_is_found_in_either_copy() {
    let setup = Setup::new();
    let (device, content, _) = filled(&setup);
    let (slot, sequence) = newest_slot(&device);
    for copy in 0..2 {
        for damage in DAMAGES {
            let device = device.fork();
            if damage == Damage::Other(block_of(slot)) {
                continue;
            }
            device.damage(copy, block_of(slot), damage);
            let db = setup.open(&device);
            assert!(newest_slot(&device).1 >= sequence);
            assert_eq!(Content::read(&db).unwrap(), content);
            assert_same(&db, &device);
        }
    }
}

/// Falling back is only right if the newer manifest was never published, which
/// nobody can tell from a slot without a good copy.
#[test]
fn an_older_manifest_is_only_opened_when_told_to() {
    let mut setup = Setup::new();
    let (device, content, _) = filled(&setup);
    let (slot, sequence) = newest_slot(&device);
    assert!(sequence > 2);
    for damage in [Damage::Bit, Damage::Garbage] {
        let damaged = device.fork();
        for copy in 0..2 {
            damaged.damage(copy, block_of(slot), damage);
        }
        let error = setup.try_open(&damaged).err().unwrap().to_string();
        assert!(error.contains("accept_metadata_loss"), "{error}");
        setup.cfg.accept_metadata_loss = true;
        setup.open(&damaged);
        setup.cfg.accept_metadata_loss = false;
    }
    // The older one: it was not needed, and the next commit writes over it. With a
    // number that can be read. Without one it may as well have been newer.
    let other = MANIFEST_PAGE_A + MANIFEST_PAGE_B - slot;
    let mut older = device.block(0, block_of(other));
    older[2000] ^= 1;
    device.put(0, block_of(other), &older);
    device.put(1, block_of(other), &older);
    let db = setup.open(&device);
    assert_eq!(Content::read(&db).unwrap(), content);
    db.flush().unwrap();
    assert!(is_clean(&check_all(&db)));
}

/// A crash in the middle of the slot write leaves the new manifest in one copy
/// and the older one in the other. Both are right, but it has to stay with one.
#[test]
fn a_manifest_in_one_copy_only_is_taken_and_stays() {
    let setup = Setup::new();
    let (device, _, _) = filled(&setup);
    let db = setup.open(&device);
    db.flush().unwrap();
    let (slot, sequence) = newest_slot(&device);
    let next = MANIFEST_PAGE_A + MANIFEST_PAGE_B - slot;
    let older = device.block(1, block_of(next));
    remap(&db, 0, 5, 777);
    db.flush().unwrap();
    assert_eq!(newest_slot(&device), (next, sequence + 1));
    drop(db);
    for copy in 0..2 {
        let device = device.fork();
        device.put(copy, block_of(next), &older);
        for _ in 0..4 {
            let db = setup.open(&device);
            assert_eq!(db.get(0, 5).unwrap(), Some(lv(777)));
            assert_eq!(db.meta_pages_repaired(), 0, "no damage, just a crash");
            assert!(device.is_same(block_of(next)));
        }
    }
}

/// Reads get the other copy without a word, until that one has a problem too.
#[test]
fn a_check_writes_blocks_again_that_a_disk_cannot_read() {
    let setup = Setup::new();
    let (device, content, pages) = filled(&setup);
    let db = setup.open(&device);
    let in_use = pages_in_use(&db, &device);
    let mut unreadable = 0;
    for &page_id in pages.keys().filter(|page_id| in_use.contains_key(page_id)).step_by(3) {
        device.set_unreadable(page_id as usize % 2, block_of(page_id));
        unreadable += 1;
    }
    assert_eq!(Content::read(&db).unwrap(), content);
    let check = check_all(&db);
    assert!(is_clean(&check), "{check:?}");
    assert_eq!((check.repaired, device.unreadable()), (unreadable, 0));
    assert_eq!(check_all(&db).repaired, 0);
}

#[test]
fn a_check_gets_past_what_no_disk_can_read() {
    let setup = Setup::new();
    let (device, _, pages) = filled(&setup);
    let db = setup.open(&device);
    db.range_delete(db.create_volume().unwrap(), 0, 10).unwrap();
    let in_use = pages_in_use(&db, &device);
    let used = pages.keys().filter(|&&page_id| page_id > MANIFEST_PAGE_B);
    let used = used.filter(|page_id| in_use.contains_key(page_id));
    let head = ManifestStore::load_latest(&db.page_store).unwrap().unwrap();
    let head = head.manifest.journal_ring_head as usize;
    device.set_unreadable(0, head);
    device.set_unreadable(1, head);
    let mut lost: Vec<PageId> = used.step_by(5).copied().collect();
    // And one between them of which there is a good copy.
    let damaged = in_use.keys().find(|page_id| **page_id > lost[0] && !lost.contains(page_id));
    device.damage(0, block_of(*damaged.unwrap()), Damage::Garbage);
    for &page_id in &lost {
        device.set_unreadable(0, block_of(page_id));
        device.set_unreadable(1, block_of(page_id));
    }
    let mut check = check_all(&db);
    check.bad.sort_unstable();
    lost.sort_unstable();
    assert_eq!((check.bad, check.bad_journal_records.len()), (lost, 1));
    assert_eq!(check.repaired, 1);
    assert_eq!(db.meta_pages_bad(), device.unreadable() / 2);

    // Nothing can be said about a device that reads nothing.
    for block in pages.keys().map(|&page_id| block_of(page_id)) {
        device.set_unreadable(0, block);
        device.set_unreadable(1, block);
    }
    assert!(db.check_pages(0, 100).is_err());
}

/// Records that were durable are not left out silently.
#[test]
fn a_lost_journal_record_is_only_left_out_when_told_to() {
    let mut setup = Setup::new();
    let device = Setup::device(1);
    let db = setup.create(&device);
    let vol = db.create_volume().unwrap();
    (0..90).for_each(|lba| remap(&db, vol, lba, 100 + lba));
    db.flush().unwrap();
    let head = ManifestStore::load_latest(&db.page_store).unwrap().unwrap();
    let head = head.manifest.journal_ring_head as usize;
    let mut contents = vec![Content::read(&db).unwrap()];
    for start in [0, 30, 60] {
        db.range_delete(vol, start, start + 10).unwrap();
        contents.push(Content::read(&db).unwrap());
    }
    drop(db);
    for lost in 0..3 {
        let device = device.crash();
        device.damage(0, head + lost, Damage::Garbage);
        assert_eq!(Content::read(&setup.open(&device.fork())).unwrap(), contents[3]);
        device.damage(1, head + lost, Damage::Garbage);
        if lost < 2 {
            let error = setup.try_open(&device).err().unwrap().to_string();
            assert!(error.contains("accept_metadata_loss"), "{error}");
        }
        setup.cfg.accept_metadata_loss = true;
        for _ in 0..3 {
            let db = setup.open(&device);
            assert_eq!(Content::read(&db).unwrap(), contents[lost], "{lost}");
        }
        setup.cfg.accept_metadata_loss = false;
        // Those behind it do not come back once another one is in its place.
        let db = setup.open(&device);
        db.range_delete(vol, 80, 90).unwrap();
        let content = Content::read(&db).unwrap();
        drop(db);
        let db = setup.open(&device.crash());
        assert_eq!(Content::read(&db).unwrap(), content);
        assert!(is_clean(&check_all(&db)));
    }
}

#[test]
fn a_missing_disk_is_no_damage() {
    let setup = Setup::new();
    let (device, content, pages) = filled(&setup);
    device.set_missing(Some(0));
    let db = setup.open(&device);
    assert_eq!(Content::read(&db).unwrap(), content);
    let check = check_all(&db);
    assert!(is_clean(&check) && check.repaired == 0, "{check:?}");
    // Now there is only one copy to damage.
    let leaf = *pages.iter().find(|(_, t)| **t == PageType::PagedLeaf).unwrap().0;
    device.damage(1, block_of(leaf), Damage::Bit);
    assert_eq!(check_all(&db).bad, [leaf]);
}

/// A scan for free pages at the start must not give away one that is zero in the
/// copy it happens to read.
#[test]
fn a_page_with_a_zero_copy_is_not_free() {
    let mut setup = Setup::new();
    setup.cfg.device_free_list_scan_on_open = true;
    let (device, content, pages) = filled(&setup);
    for (copy, reclaim) in [(0, true), (1, true), (0, false), (1, false)] {
        setup.cfg.reclaim_orphans_on_open = reclaim;
        let device = device.fork();
        for &page_id in pages.keys() {
            device.damage(copy, block_of(page_id), Damage::Zeros);
        }
        let db = setup.open(&device);
        assert_eq!(Content::read(&db).unwrap(), content);
        // What is written now must not go there.
        fill(&db);
        let report = db.verify(Default::default()).unwrap();
        assert!(report.is_clean(), "{:?}", report.issues);
        let content = Content::read(&db).unwrap();
        drop(db);
        assert_eq!(Content::read(&setup.open(&device)).unwrap(), content);
    }
}

/// Random work, a crash at a random write or flush that loses any of the writes
/// since the last flush in each copy, then damage to one copy of everything that is
/// not lucky. Again and again: never an error, and what was there is there.
#[test]
fn crashes_and_damage_to_one_copy_lose_nothing() {
    crash_often(true);
}

/// Copies that differ after a crash are no reason for an alarm.
#[test]
fn crashes_alone_are_no_damage() {
    crash_often(false);
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

fn crash_often(damage: bool) {
    let seed = number("CRASH_SEED", 1);
    for seed in seed..seed + number("CRASH_SEEDS", 2) {
        crash_and_damage(seed, number("CRASH_ROUNDS", 25), damage);
    }
}

fn crash_and_damage(seed: u64, rounds: u64, damage: bool) {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let setup = Setup::new();
    let mut device = Setup::device(seed);
    drop(setup.create(&device));
    // What may be there after the crash.
    let mut possible = vec![Content::read(&setup.open(&device)).unwrap()];
    for round in 0..rounds {
        let context = format!("seed {seed} round {round}");
        if damage {
            damage_one_copy(&device, &mut rng);
        }
        let db = match setup.try_open(&device) {
            Ok(db) => db,
            Err(error) => panic!("{context}: {error}"),
        };
        let mut content = Content::read(&db).unwrap();
        assert!(possible.contains(&content), "{context}: {}", content.differs_from(&possible));
        let check = check_all(&db);
        assert!(is_clean(&check), "{context}: {check:?}");
        assert!(damage || db.meta_pages_repaired() == 0, "{context}: {check:?}");
        let report = db.verify(Default::default()).unwrap();
        assert!(report.is_clean(), "{context}: {:?}", report.issues);
        assert_eq!(report.orphan_pages, [], "{context}: lost");
        assert_same(&db, &device);
        device.crash_after(rng.gen_range(0..400));
        let image = loop {
            let before = content.clone();
            step(&db, &mut rng, &mut content);
            if let Some(image) = device.crashed() {
                possible = vec![before, content];
                break image;
            }
        };
        drop(db);
        device = image;
    }
}

/// Anything that ends with everything on disk; `content` is what that is.
fn step(db: &Db, rng: &mut ChaCha8Rng, content: &mut Content) {
    let volumes = db.volumes();
    let vol = volumes[rng.gen_range(0..volumes.len())];
    let snapshots: Vec<SnapshotId> = content.snapshots.keys().copied().collect();
    match rng.gen_range(0..10) {
        0 if volumes.len() < 5 => {
            db.create_volume().unwrap();
        }
        1 if snapshots.len() < 4 => {
            db.take_snapshot(vol).unwrap();
        }
        2 if volumes.len() < 5 && !snapshots.is_empty() => {
            db.clone_volume(snapshots[rng.gen_range(0..snapshots.len())]).unwrap();
        }
        3 if !snapshots.is_empty() => {
            // Refused if there are clones of it.
            let _ = db.drop_snapshot(snapshots[0]);
        }
        4 => {
            let start = rng.gen_range(0..200);
            db.range_delete(vol, start, start + rng.gen_range(1..50)).unwrap();
        }
        _ => {
            for _ in 0..rng.gen_range(1..60) {
                remap(db, vol, rng.gen_range(0..2000), rng.gen_range(1..5000));
            }
            for _ in 0..rng.gen_range(0..4) {
                let (n, to) = (rng.gen_range(0..DEDUP), rng.gen_range(1..200));
                db.put_dedup(h(n), dv(to)).unwrap();
            }
            db.flush().unwrap();
        }
    }
    *content = Content::read(db).unwrap();
}

fn damage_one_copy(device: &TwoCopies, rng: &mut ChaCha8Rng) {
    let often = rng.gen_bool(0.5);
    for block in 0..JOURNAL_BLOCKS + PAGES {
        // The manifest slots and the journal are few.
        let special = block < block_of(crate::types::FIRST_DATA_PAGE);
        if rng.gen_bool(if special { 0.5 } else if often { 0.3 } else { 0.01 }) {
            let damage = match rng.gen_range(0..8) {
                0..3 => Damage::Bit,
                3..5 => Damage::Garbage,
                5 => Damage::Zeros,
                // Elsewhere for sure, see `Page::seal_at`.
                _ => Damage::Other(block ^ 1),
            };
            let copy = rng.gen_range(0..2);
            // Unless what it had long ago went there the same way. That is whole and
            // in its place, which only a comparison of the copies finds.
            let place = |block: usize| device.block(copy, block)[OFF_FLAGS + 3];
            let returns = !special && 1 + block_page(block) % 251 == u64::from(place(block ^ 1));
            let damage = match damage {
                Damage::Other(_) if returns => Damage::Garbage,
                damage => damage,
            };
            device.damage(copy, block, damage);
        }
    }
}

/// The check while everything else goes on: no false alarm, no harm.
#[test]
fn a_check_during_work_finds_nothing() {
    let setup = Setup::new();
    let device = Setup::device(3);
    let db = setup.create(&device);
    let stop = std::sync::atomic::AtomicBool::new(false);
    struct Stop<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
    std::thread::scope(|scope| {
        let stopping = Stop(&stop);
        let checks = scope.spawn(|| {
            let mut checks = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let check = check_all(&db);
                assert!(is_clean(&check) && check.repaired == 0, "{check:?}");
                checks += 1;
            }
            checks
        });
        let mut rng = ChaCha8Rng::seed_from_u64(3);
        let mut content = Content::default();
        for _ in 0..150 {
            step(&db, &mut rng, &mut content);
        }
        drop(stopping);
        assert!(checks.join().unwrap() > 10);
        assert_eq!(Content::read(&db).unwrap(), content);
    });
}
