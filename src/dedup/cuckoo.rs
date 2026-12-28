//! L3: on-disk cuckoo hash table for dedup_index.
//!
//! # Layout
//!
//! - Total bucket count `N` is fixed at `create()` time and recorded in the
//!   page-map root's `head_extra` (with the two hash seeds). Buckets are
//!   packed into 4 KiB data pages — [`BUCKETS_PER_PAGE`] buckets per page.
//!   Page index `i` covers buckets `[i * BUCKETS_PER_PAGE, (i+1) *
//!   BUCKETS_PER_PAGE)`; each page acts as one associative candidate set.
//! - The `page_idx -> PageId` table is a COW [`crate::page_map::PageMap`]
//!   (sparse — data pages are allocated lazily on first write). Databases
//!   written before the page map carry a linked meta chain instead
//!   ([`crate::paged_meta`]); it is read once at open and replaced by a map
//!   on the first checkpoint.
//!
//! # Lookup
//!
//! Two candidate buckets per key, computed by `xxh3_with_seed(hash,
//! seed_i) % N`. Each candidate bucket identifies a 4 KiB data page; the
//! entry can live in any of that page's slots.
//!
//! # Mutation: COW transactions, never in place
//!
//! Every mutation runs in a [`CuckooTxn`] over PRIVATE copies of the pages
//! it touches; [`CuckooTxn::finish`] seals each dirty page into a FRESH pid.
//! Nothing reachable from the published manifest is rewritten:
//!
//! - In a database the sync cycle drains one BFG's staged mutations through
//!   a txn ([`crate::dedup::DedupIndex::prepare_checkpoint`]), writes the
//!   fresh data pages + a fresh page map with the checkpoint's page batch,
//!   publishes the new map root in the manifest, and only then
//!   [`installs`](CuckooHash::install_checkpoint) the new pids and frees the
//!   superseded ones. A crash anywhere recovers the table exactly as the last
//!   published manifest names it.
//! - The online-resize walker copies OLD into NEW through txns installed
//!   immediately ([`CuckooHash::install_pages`]); those pids join the map at
//!   the next checkpoint (a crash loses only idempotent copies).
//! - Standalone tables (tests, tools) use the eager wrappers ([`Self::put`],
//!   [`Self::delete`], …), which install immediately too.
//!
//! Insert is idempotent: if `hash` already lives in either candidate page
//! the value is overwritten. Otherwise it is placed in the emptier candidate
//! page; if both are full a cuckoo eviction chain runs, bounded by
//! [`MAX_CUCKOO_CHAIN`]. A chain that cannot finish is rolled back and the
//! entry DROPPED (a future dedup miss, never an error).
//!
//! # Concurrency
//!
//! Readers take the page's shard lock (`bucket_locks`) around the
//! `page_table` read + page fetch; installs take the same lock around the
//! `page_table` swap + cache insert, so a reader sees the old pid with its
//! old page or the new pid with its (already written) new page, and a
//! superseded pid is never fetched after its install. Writers are serialised
//! by the caller: the database's dedup checkpoint lock, or `write_lock` for
//! the eager wrappers.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::cache::PageCache;
use crate::ckpt_pool::CheckpointPool;
use crate::dedup_types::{DEDUP_VALUE_SIZE, DedupValue, HASH_SIZE, Hash8};
use crate::error::{MetaDbError, Result};
#[cfg(test)]
use crate::metrics::DedupPutStageTimings;
use crate::page::{PAGE_PAYLOAD_SIZE, Page, PageHeader, PageType};
use crate::page_map::{PageMap, PageMapCheckpoint, PageMapKind};
use crate::page_store::PageStore;
use crate::paged_meta;
use crate::types::{Lsn, NULL_PAGE, PageId};

pub const ENTRY_BYTES: usize = HASH_SIZE + DEDUP_VALUE_SIZE;
pub const ENTRIES_PER_BUCKET: usize = 4;
pub const BUCKET_BYTES: usize = ENTRY_BYTES * ENTRIES_PER_BUCKET; // 144
/// Bytes reserved at the front of every data page for the presence
/// bitmap (1 bit per slot). At BUCKETS_PER_PAGE = 28 and 4 slots each
/// we have 112 slots, fitting in 14 bytes; round up to 16 for
/// alignment.
pub const PRESENCE_BITMAP_BYTES: usize = 16;
pub const BUCKETS_PER_PAGE: usize = (PAGE_PAYLOAD_SIZE - PRESENCE_BITMAP_BYTES) / BUCKET_BYTES;
pub const SLOTS_PER_PAGE: usize = BUCKETS_PER_PAGE * ENTRIES_PER_BUCKET;
pub const MAX_CUCKOO_CHAIN: usize = 64;

/// Owner-specific bytes in the page-map root (and the legacy meta-chain
/// head): `bucket_count u64 + seed1 u64 + seed2 u64`.
const HEAD_EXTRA_BYTES: usize = 24;

/// `key_count` marker of the legacy meta-chain pages.
const META_KEY_COUNT_MARKER: u16 = 0xFFFF;
const DATA_KEY_COUNT_MARKER: u16 = 0;

const _: () = {
    assert!(BUCKETS_PER_PAGE * BUCKET_BYTES + PRESENCE_BITMAP_BYTES <= PAGE_PAYLOAD_SIZE);
    // Sanity: presence bitmap must cover every slot.
    assert!(SLOTS_PER_PAGE <= PRESENCE_BITMAP_BYTES * 8);
    assert!(HEAD_EXTRA_BYTES <= crate::page_map::HEAD_EXTRA_MAX);
};

/// Number of per-page mutexes serialising readers against installs. A
/// power of two makes the `page_idx & (N - 1)` mask cheap.
const BUCKET_LOCK_SHARDS: usize = 8192;

/// Data pages a full walk reads per request.
pub(crate) const WALK_BATCH_PAGES: usize = 256;

#[cfg(test)]
#[derive(Clone, Copy)]
pub(crate) struct CuckooPutEntry {
    pub hash: Hash8,
    pub value: DedupValue,
}

/// Outcome of a non-evicting insert ([`CuckooTxn::put_if_absent`] /
/// [`CuckooTxn::put_overwrite`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PutIfAbsentOutcome {
    /// The hash was absent and is now placed.
    Inserted,
    /// The hash already lived in this table. `put_if_absent` leaves it
    /// untouched (the walker NEVER overwrites: the OLD value it carries may
    /// be stale); `put_overwrite` replaced its value.
    AlreadyPresent,
    /// Both candidate pages were full; nothing was placed (a future dedup
    /// miss, not an error).
    Dropped,
}

/// Per-migration-step tally of the standalone walker helpers.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct MigratePageStats {
    pub inserted: u64,
    pub already_present: u64,
    pub dropped: u64,
}

pub struct CuckooHash {
    bucket_count: u64,
    seed1: u64,
    seed2: u64,
    page_store: Arc<PageStore>,
    page_cache: Arc<PageCache>,
    inner: Mutex<Inner>,
    /// Per-page-shard mutexes ordering readers against installs (see the
    /// module doc).
    bucket_locks: [Mutex<()>; BUCKET_LOCK_SHARDS],
    /// Serialises the eager single-shot wrappers. Database code never uses
    /// them; it serialises its txns with the dedup checkpoint lock instead.
    write_lock: Mutex<()>,
}

struct Inner {
    /// `page_table[page_idx] = PageId`, or 0 if no page is allocated yet.
    /// Fixed length (`ceil(bucket_count / BUCKETS_PER_PAGE)`).
    page_table: Vec<PageId>,
    /// Durable layout of `page_table`, as last written.
    map: PageMap,
    /// `page_idx` whose pid was installed after `map` was written (resize
    /// copies); the next checkpoint rewrites their map nodes.
    dirty: Vec<usize>,
    /// Pids replaced in memory but still reachable from the published
    /// manifest; freed once the next checkpoint's manifest is durable.
    superseded: Vec<PageId>,
    /// Legacy linked meta chain this table was opened from. Until the first
    /// map write it is what the manifest names; then it is superseded.
    legacy_chain: Vec<PageId>,
    /// Approximate number of occupied slots; used for `len()` and
    /// load-factor reporting. Recomputed exactly by `recount()`.
    approx_len: u64,
}

/// Sealed pages produced by one [`CuckooTxn`].
pub(crate) struct PageSet {
    /// `(page_idx, fresh pid, sealed page)` per dirty page.
    pages: Vec<(usize, PageId, Arc<Page>)>,
    /// Pids the fresh pages replace (0 = previously unallocated, omitted).
    replaced: Vec<PageId>,
    len_delta: i64,
}

impl PageSet {
    pub(crate) fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    fn sealed(&self) -> impl Iterator<Item = (PageId, Arc<Page>)> + '_ {
        self.pages.iter().map(|(_, pid, page)| (*pid, page.clone()))
    }

    pub(crate) fn append_sealed_pages(&self, out: &mut Vec<(PageId, Arc<Page>)>) {
        out.extend(self.sealed());
    }
}

/// One table's share of a database checkpoint: the drained pages plus the
/// rewritten page map. Built by [`CuckooHash::build_checkpoint`].
pub(crate) struct TableCheckpoint {
    set: PageSet,
    /// `None` when the map is unchanged (nothing installed since it was
    /// written and nothing drained).
    map: Option<PageMapCheckpoint>,
    /// Root the manifest must name after this checkpoint.
    root: PageId,
}

impl TableCheckpoint {
    pub(crate) fn root(&self) -> PageId {
        self.root
    }

    pub(crate) fn is_noop(&self) -> bool {
        self.set.is_empty() && self.map.is_none()
    }

    /// Every fresh page to write (and sync) before the manifest naming
    /// [`Self::root`] is published.
    pub(crate) fn append_sealed_pages(&self, out: &mut Vec<(PageId, Arc<Page>)>) {
        out.extend(self.set.sealed());
        if let Some(map) = &self.map {
            out.extend(map.sealed.iter().cloned());
        }
    }

    fn fresh_pids(&self) -> Vec<PageId> {
        let mut pids: Vec<PageId> = self.set.pages.iter().map(|(_, pid, _)| *pid).collect();
        if let Some(map) = &self.map {
            pids.extend(map.fresh_pids());
        }
        pids
    }
}

/// Pages one [`CuckooTxn::prefetch`] batch reads: 4 MiB, one device request of
/// onyx's metadata volume. Tiny in tests, so that their tables span several.
const PREFETCH_BATCH_PAGES: usize = if cfg!(test) { 4 } else { 1024 };

/// Private working copy of one data page inside a txn.
struct TxnPage {
    old_pid: PageId,
    page: Page,
    bitmap: u128,
    dirty: bool,
}

/// A single-threaded batch of mutations over private page copies. See the
/// module doc. Dropping a txn without [`Self::finish`] discards it.
pub(crate) struct CuckooTxn<'a> {
    table: &'a CuckooHash,
    pages: HashMap<usize, TxnPage>,
    len_delta: i64,
}

impl<'a> CuckooTxn<'a> {
    fn new(table: &'a CuckooHash) -> Self {
        Self {
            table,
            pages: HashMap::new(),
            len_delta: 0,
        }
    }

    /// Load every candidate page of `hashes` in batches so the mutations below
    /// do not fault pages in one at a time. With a `pool` the batches are read
    /// side by side: the pages are scattered over the whole table and mostly
    /// cold, and one batch after the other left the disks idle (onyx mixed load
    /// 2026-12-23: 95 % of the checkpoint's dedup step was this wait, 4 of
    /// every 10 s of a checkpoint).
    pub(crate) fn prefetch(
        &mut self,
        hashes: impl Iterator<Item = Hash8>,
        pool: Option<&CheckpointPool>,
    ) -> Result<()> {
        let mut want: Vec<usize> = Vec::new();
        for hash in hashes {
            let (b1, b2) = self.table.candidate_buckets(&hash);
            want.push(bucket_offset(b1).0);
            want.push(bucket_offset(b2).0);
        }
        want.sort_unstable();
        want.dedup();
        want.retain(|idx| !self.pages.contains_key(idx));
        let resolved: Vec<(usize, PageId)> = {
            let inner = self.table.inner.lock();
            want.iter()
                .map(|&idx| (idx, inner.page_table.get(idx).copied().unwrap_or(0)))
                .collect()
        };
        let existing: Vec<(usize, PageId)> =
            resolved.iter().copied().filter(|&(_, pid)| pid != 0).collect();
        let page_cache = &self.table.page_cache;
        let load = |chunk: &[(usize, PageId)]| -> Result<Vec<(usize, TxnPage)>> {
            let pids: Vec<PageId> = chunk.iter().map(|&(_, pid)| pid).collect();
            let pages = page_cache.get_many(&pids)?;
            Ok(chunk
                .iter()
                .zip(pages)
                .map(|(&(idx, old_pid), page)| {
                    let page = (*page).clone();
                    let bitmap = read_bitmap(&page);
                    let page = TxnPage {
                        old_pid,
                        page,
                        bitmap,
                        dirty: false,
                    };
                    (idx, page)
                })
                .collect())
        };
        let loaded: Vec<Vec<(usize, TxnPage)>> = match pool {
            Some(pool) if existing.len() > PREFETCH_BATCH_PAGES => pool.install(|| {
                use rayon::prelude::*;
                existing
                    .par_chunks(PREFETCH_BATCH_PAGES)
                    .map(load)
                    .collect::<Result<_>>()
            })?,
            _ => existing
                .chunks(PREFETCH_BATCH_PAGES)
                .map(load)
                .collect::<Result<_>>()?,
        };
        self.pages.extend(loaded.into_iter().flatten());
        for (idx, pid) in resolved {
            if pid == 0 {
                self.pages.entry(idx).or_insert_with(|| TxnPage {
                    old_pid: 0,
                    page: new_data_page(),
                    bitmap: 0,
                    dirty: false,
                });
            }
        }
        Ok(())
    }

    fn page(&mut self, page_idx: usize) -> Result<&mut TxnPage> {
        if !self.pages.contains_key(&page_idx) {
            let pid = {
                let inner = self.table.inner.lock();
                *inner.page_table.get(page_idx).ok_or_else(|| {
                    MetaDbError::Corruption(format!(
                        "cuckoo page_idx {page_idx} outside page_table len {}",
                        inner.page_table.len()
                    ))
                })?
            };
            let state = if pid == 0 {
                TxnPage {
                    old_pid: 0,
                    page: new_data_page(),
                    bitmap: 0,
                    dirty: false,
                }
            } else {
                let page = (*self.table.page_cache.get(pid)?).clone();
                let bitmap = read_bitmap(&page);
                TxnPage {
                    old_pid: pid,
                    page,
                    bitmap,
                    dirty: false,
                }
            };
            self.pages.insert(page_idx, state);
        }
        Ok(self.pages.get_mut(&page_idx).expect("just inserted"))
    }

    /// Candidate page indices of `hash` (one when both buckets share a page).
    fn candidate_pages(&self, hash: &Hash8) -> ([(usize, usize); 2], usize) {
        let (b1, b2) = self.table.candidate_buckets(hash);
        let c1 = bucket_offset(b1);
        let c2 = bucket_offset(b2);
        if c1.0 == c2.0 {
            ([c1, c2], 1)
        } else {
            ([c1, c2], 2)
        }
    }

    fn find(&mut self, hash: &Hash8) -> Result<Option<(usize, usize)>> {
        let (cands, n) = self.candidate_pages(hash);
        for &(page_idx, _) in &cands[..n] {
            let p = self.page(page_idx)?;
            if let Some(slot) = find_slot_in_loaded_page(&p.page, p.bitmap, hash) {
                return Ok(Some((page_idx, slot)));
            }
        }
        Ok(None)
    }

    #[cfg(test)]
    pub(crate) fn get(&mut self, hash: &Hash8) -> Result<Option<DedupValue>> {
        Ok(match self.find(hash)? {
            Some((page_idx, slot)) => Some(read_slot(&self.page(page_idx)?.page, slot).1),
            None => None,
        })
    }

    /// Remove `hash`. Returns whether an entry was cleared.
    pub(crate) fn delete(&mut self, hash: &Hash8) -> Result<bool> {
        let Some((page_idx, slot)) = self.find(hash)? else {
            return Ok(false);
        };
        let p = self.page(page_idx)?;
        clear_slot(&mut p.page, slot);
        p.bitmap &= !(1u128 << slot);
        p.dirty = true;
        self.len_delta -= 1;
        Ok(true)
    }

    fn try_insert_empty(
        &mut self,
        page_idx: usize,
        bucket_in_page: usize,
        hash: &Hash8,
        value: &DedupValue,
    ) -> Result<bool> {
        let p = self.page(page_idx)?;
        let Some(slot) = first_empty_slot_in_loaded_page(&p.bitmap, bucket_in_page) else {
            return Ok(false);
        };
        write_slot(&mut p.page, slot, hash, value);
        p.bitmap |= 1u128 << slot;
        p.dirty = true;
        self.len_delta += 1;
        Ok(true)
    }

    fn free_slots(&mut self, page_idx: usize) -> Result<usize> {
        Ok(SLOTS_PER_PAGE - self.page(page_idx)?.bitmap.count_ones() as usize)
    }

    /// Insert / overwrite `hash → value` with the evicting placement policy.
    /// Returns `false` if the table is saturated for this hash: the eviction
    /// chain is rolled back and the entry dropped.
    pub(crate) fn put(&mut self, hash: Hash8, value: DedupValue) -> Result<bool> {
        if let Some((page_idx, slot)) = self.find(&hash)? {
            let p = self.page(page_idx)?;
            write_slot(&mut p.page, slot, &hash, &value);
            p.dirty = true;
            return Ok(true);
        }
        let (mut cands, n) = self.candidate_pages(&hash);
        // Emptier candidate first: always preferring b1 creates locally full
        // pages long before the global load factor is high.
        if n == 2 && self.free_slots(cands[1].0)? > self.free_slots(cands[0].0)? {
            cands.swap(0, 1);
        }
        for &(page_idx, bip) in &cands[..n] {
            if self.try_insert_empty(page_idx, bip, &hash, &value)? {
                return Ok(true);
            }
        }
        self.evict_and_insert(cands[0], hash, value)
    }

    fn evict_and_insert(
        &mut self,
        start: (usize, usize),
        mut hash: Hash8,
        mut value: DedupValue,
    ) -> Result<bool> {
        // Record each displaced victim so a saturated chain can be undone,
        // leaving the table exactly as it was (the hash is then absent, never
        // half-placed).
        let mut undo: Vec<(usize, usize, Hash8, DedupValue)> = Vec::new();
        let mut current = start;
        for step in 0..MAX_CUCKOO_CHAIN {
            if self.try_insert_empty(current.0, current.1, &hash, &value)? {
                return Ok(true);
            }
            let seed = hash[step % hash.len()] as usize;
            let slot = (current.1 * ENTRIES_PER_BUCKET + seed + step) % SLOTS_PER_PAGE;
            let p = self.page(current.0)?;
            let (victim_hash, victim_value) = read_slot(&p.page, slot);
            write_slot(&mut p.page, slot, &hash, &value);
            p.dirty = true;
            undo.push((current.0, slot, victim_hash, victim_value));
            hash = victim_hash;
            value = victim_value;
            current = bucket_offset(self.table.alternate_bucket_for_page(&hash, current.0));
        }
        for (page_idx, slot, victim_hash, victim_value) in undo.into_iter().rev() {
            let p = self.page(page_idx)?;
            write_slot(&mut p.page, slot, &victim_hash, &victim_value);
        }
        Ok(false)
    }

    /// Non-evicting insert used while a resize is in progress: overwrite
    /// (`overwrite`) or skip a present hash; else pack into an allocated
    /// candidate page with room (most free first), allocate a page only when
    /// neither has room, drop when both are full. Bounding placement to the
    /// two candidate pages keeps "at most one copy per hash" trivially true
    /// across the resize walker and the drain.
    fn put_no_evict(
        &mut self,
        hash: Hash8,
        value: DedupValue,
        overwrite: bool,
    ) -> Result<PutIfAbsentOutcome> {
        if let Some((page_idx, slot)) = self.find(&hash)? {
            if overwrite {
                let p = self.page(page_idx)?;
                write_slot(&mut p.page, slot, &hash, &value);
                p.dirty = true;
            }
            return Ok(PutIfAbsentOutcome::AlreadyPresent);
        }
        let (cands, n) = self.candidate_pages(&hash);
        let mut best: Option<((usize, usize), usize)> = None;
        let mut unallocated: Option<(usize, usize)> = None;
        for &cand in &cands[..n] {
            let allocated = self.page(cand.0)?.old_pid != 0 || self.page(cand.0)?.dirty;
            let free = self.free_slots(cand.0)?;
            if !allocated {
                unallocated.get_or_insert(cand);
                continue;
            }
            if free > 0 && best.is_none_or(|(_, f)| free > f) {
                best = Some((cand, free));
            }
        }
        let target = match (best, unallocated) {
            (Some((cand, _)), _) => cand,
            (None, Some(cand)) => cand,
            (None, None) => return Ok(PutIfAbsentOutcome::Dropped),
        };
        if self.try_insert_empty(target.0, target.1, &hash, &value)? {
            Ok(PutIfAbsentOutcome::Inserted)
        } else {
            Ok(PutIfAbsentOutcome::Dropped)
        }
    }

    pub(crate) fn put_if_absent(
        &mut self,
        hash: Hash8,
        value: DedupValue,
    ) -> Result<PutIfAbsentOutcome> {
        self.put_no_evict(hash, value, false)
    }

    pub(crate) fn put_overwrite(
        &mut self,
        hash: Hash8,
        value: DedupValue,
    ) -> Result<PutIfAbsentOutcome> {
        self.put_no_evict(hash, value, true)
    }

    /// Seal every dirty page into a fresh pid. Nothing is written or
    /// installed; the caller writes [`PageSet`] and installs it.
    pub(crate) fn finish(self, generation: Lsn) -> Result<PageSet> {
        let mut dirty: Vec<(usize, TxnPage)> =
            self.pages.into_iter().filter(|(_, p)| p.dirty).collect();
        dirty.sort_unstable_by_key(|(idx, _)| *idx);
        if dirty.is_empty() {
            return Ok(PageSet {
                pages: Vec::new(),
                replaced: Vec::new(),
                len_delta: self.len_delta,
            });
        }
        let fresh = self.table.page_store.allocate_batch(dirty.len())?;
        let mut pages = Vec::with_capacity(dirty.len());
        let mut replaced = Vec::new();
        for ((page_idx, mut p), pid) in dirty.into_iter().zip(fresh) {
            write_bitmap(&mut p.page, p.bitmap);
            let mut header = match p.page.header() {
                Ok(header) => header,
                Err(err) => {
                    let pids: Vec<PageId> = pages.iter().map(|(_, pid, _)| *pid).collect();
                    self.table.free_quietly(&pids);
                    return Err(err);
                }
            };
            header.generation = generation.max(header.generation);
            p.page.write_header(&header);
            p.page.seal_at(pid, self.table.page_store.seal_epoch());
            if p.old_pid != 0 {
                replaced.push(p.old_pid);
            }
            pages.push((page_idx, pid, Arc::new(p.page)));
        }
        Ok(PageSet {
            pages,
            replaced,
            len_delta: self.len_delta,
        })
    }
}

impl CuckooHash {
    pub fn create(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        bucket_count: u64,
        seed1: u64,
        seed2: u64,
    ) -> Result<Self> {
        if bucket_count == 0 {
            return Err(MetaDbError::InvalidArgument(
                "cuckoo bucket_count must be > 0".into(),
            ));
        }
        let total_pages = bucket_count.div_ceil(BUCKETS_PER_PAGE as u64) as usize;
        let me = Self::with_inner(
            page_store,
            page_cache,
            bucket_count,
            seed1,
            seed2,
            Inner {
                page_table: vec![0; total_pages],
                map: PageMap::empty(PageMapKind::Cuckoo),
                dirty: Vec::new(),
                superseded: Vec::new(),
                legacy_chain: Vec::new(),
                approx_len: 0,
            },
        );
        // Write the (empty) map so `root()` names a durable page before the
        // caller's manifest references it. Fresh pids: nothing published yet.
        me.write_map_standalone()?;
        Ok(me)
    }

    fn with_inner(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        bucket_count: u64,
        seed1: u64,
        seed2: u64,
        inner: Inner,
    ) -> Self {
        Self {
            bucket_count,
            seed1,
            seed2,
            page_store,
            page_cache,
            inner: Mutex::new(inner),
            bucket_locks: std::array::from_fn(|_| Mutex::new(())),
            write_lock: Mutex::new(()),
        }
    }

    /// Open the table whose manifest head is `root`: a page-map root, or the
    /// head of a legacy linked meta chain.
    pub fn open(page_store: Arc<PageStore>, page_cache: Arc<PageCache>, root: PageId) -> Result<Self> {
        let head = page_store.read_page(root)?;
        let (map, page_table, head_extra, legacy_chain) = if PageMap::is_root_page(&head)? {
            let (map, table, extra) = PageMap::open(&page_store, root, PageMapKind::Cuckoo)?;
            (map, table, extra, Vec::new())
        } else {
            let read = paged_meta::read_chain(
                &page_store,
                root,
                PageType::CuckooData,
                META_KEY_COUNT_MARKER,
                HEAD_EXTRA_BYTES,
            )?;
            (
                PageMap::empty(PageMapKind::Cuckoo),
                read.page_table,
                read.head_extra,
                read.chain_pids,
            )
        };
        if head_extra.len() != HEAD_EXTRA_BYTES {
            return Err(MetaDbError::Corruption(format!(
                "cuckoo head {root}: head_extra of {} bytes, expected {HEAD_EXTRA_BYTES}",
                head_extra.len()
            )));
        }
        let bucket_count = u64::from_le_bytes(head_extra[0..8].try_into().unwrap());
        let seed1 = u64::from_le_bytes(head_extra[8..16].try_into().unwrap());
        let seed2 = u64::from_le_bytes(head_extra[16..24].try_into().unwrap());
        let total_pages = bucket_count.div_ceil(BUCKETS_PER_PAGE as u64) as usize;
        if bucket_count == 0 || page_table.len() != total_pages {
            return Err(MetaDbError::Corruption(format!(
                "cuckoo head {root}: page table of {} entries for {bucket_count} buckets",
                page_table.len()
            )));
        }
        // Whoever walks the table after this (the index fills its filter) counts
        // the entries and calls `set_len`.
        Ok(Self::with_inner(
            page_store,
            page_cache,
            bucket_count,
            seed1,
            seed2,
            Inner {
                page_table,
                map,
                dirty: Vec::new(),
                superseded: Vec::new(),
                legacy_chain,
                approx_len: 0,
            },
        ))
    }

    /// Head pid the manifest names for the table's current durable state: the
    /// page-map root, or the legacy chain head before the first map write.
    pub fn meta_page_id(&self) -> PageId {
        let inner = self.inner.lock();
        if inner.map.root() != NULL_PAGE {
            inner.map.root()
        } else {
            inner.legacy_chain.first().copied().unwrap_or(NULL_PAGE)
        }
    }

    pub fn bucket_count(&self) -> u64 {
        self.bucket_count
    }

    /// Number of entries in the page table = total data pages this modulus
    /// spans (allocated or not). Used by the online-resize walker to bound its
    /// pass over the OLD table.
    pub(crate) fn page_count(&self) -> usize {
        self.inner.lock().page_table.len()
    }

    pub fn seeds(&self) -> (u64, u64) {
        (self.seed1, self.seed2)
    }

    /// Approximate live entry count. Tracks insert / delete deltas;
    /// callers that need an exact figure should use [`recount`].
    pub fn approx_len(&self) -> u64 {
        self.inner.lock().approx_len
    }

    pub(crate) fn set_len(&self, entries: u64) {
        self.inner.lock().approx_len = entries;
    }

    /// Whether anything was installed since the map was last written (or the
    /// table still carries a legacy chain) — i.e. the next checkpoint must
    /// rewrite the map even with nothing to drain.
    pub(crate) fn map_needs_write(&self) -> bool {
        let inner = self.inner.lock();
        !inner.dirty.is_empty() || !inner.superseded.is_empty() || inner.map.root() == NULL_PAGE
    }

    /// Start a mutation batch. The caller serialises txns (one writer).
    pub(crate) fn txn(&self) -> CuckooTxn<'_> {
        CuckooTxn::new(self)
    }

    /// Look up `hash`. Returns `Some(value)` if the hash lives in
    /// either candidate bucket, else `None`.
    pub fn get(&self, hash: &Hash8) -> Result<Option<DedupValue>> {
        let (b1, b2) = self.candidate_buckets(hash);
        if let Some(v) = self.read_bucket_for(hash, b1)? {
            return Ok(Some(v));
        }
        if b2 != b1 {
            if let Some(v) = self.read_bucket_for(hash, b2)? {
                return Ok(Some(v));
            }
        }
        Ok(None)
    }

    /// Install a txn's pages immediately: swap the new pids into the page
    /// table (under each page's shard lock, so readers move from the old
    /// page to the already-written new one atomically) and queue the
    /// replaced pids for release after the next published checkpoint. The
    /// caller must have written `set`'s pages first.
    pub(crate) fn install_pages(&self, set: PageSet) {
        let idxs: Vec<usize> = set.pages.iter().map(|(idx, _, _)| *idx).collect();
        self.swap_in(&set);
        let mut inner = self.inner.lock();
        inner.dirty.extend(idxs);
        inner.superseded.extend(set.replaced);
        bump(&mut inner.approx_len, set.len_delta);
    }

    fn swap_in(&self, set: &PageSet) {
        for (page_idx, pid, page) in &set.pages {
            let _shard = self.bucket_locks[page_idx & (BUCKET_LOCK_SHARDS - 1)].lock();
            self.page_cache.replace_or_insert(*pid, page.clone());
            self.inner.lock().page_table[*page_idx] = *pid;
        }
        for pid in &set.replaced {
            self.page_cache.invalidate(*pid);
        }
    }

    /// Build this table's checkpoint from a drained txn: the new map covers
    /// `set` plus everything installed since the map was last written. The
    /// map root is the head the manifest must name; nothing is installed.
    pub(crate) fn build_checkpoint(&self, set: PageSet, generation: Lsn) -> Result<TableCheckpoint> {
        // Snapshot under the lock, build outside it: readers take `inner`
        // on every lookup. The map only changes at install, which the
        // caller's writer serialisation orders after this.
        let (map, mut table, mut dirty) = {
            let inner = self.inner.lock();
            let needs_map = !set.is_empty()
                || !inner.dirty.is_empty()
                || !inner.superseded.is_empty()
                || inner.map.root() == NULL_PAGE;
            if !needs_map {
                let root = inner.map.root();
                return Ok(TableCheckpoint {
                    set,
                    map: None,
                    root,
                });
            }
            (
                inner.map.clone(),
                inner.page_table.clone(),
                inner.dirty.clone(),
            )
        };
        for (page_idx, pid, _) in &set.pages {
            table[*page_idx] = *pid;
            dirty.push(*page_idx);
        }
        let head_extra = self.head_extra();
        let map = match map.checkpoint(&self.page_store, &head_extra, &table, &dirty, generation) {
            Ok(map) => map,
            Err(err) => {
                let pids: Vec<PageId> = set.pages.iter().map(|(_, pid, _)| *pid).collect();
                self.free_quietly(&pids);
                return Err(err);
            }
        };
        let root = map.root();
        Ok(TableCheckpoint {
            set,
            map: Some(map),
            root,
        })
    }

    /// The pids [`Self::install_checkpoint`] will return for `ckpt`, without
    /// installing it. Stable until then: the caller holds the dedup
    /// checkpoint lock, which every other writer of the table takes too.
    pub(crate) fn checkpoint_superseded(&self, ckpt: &TableCheckpoint) -> Vec<PageId> {
        let mut out = ckpt.set.replaced.clone();
        if let Some(map) = &ckpt.map {
            let inner = self.inner.lock();
            out.extend(map.superseded.iter().copied());
            out.extend(inner.superseded.iter().copied());
            out.extend(inner.legacy_chain.iter().copied());
        }
        out
    }

    /// Install a checkpoint whose manifest is now durable. Returns every pid
    /// the published state no longer references (replaced data pages, the
    /// old map, a migrated legacy chain); the caller frees them.
    pub(crate) fn install_checkpoint(&self, ckpt: TableCheckpoint) -> Vec<PageId> {
        let TableCheckpoint { set, map, .. } = ckpt;
        self.swap_in(&set);
        let mut inner = self.inner.lock();
        bump(&mut inner.approx_len, set.len_delta);
        let mut freed = set.replaced;
        if let Some(map) = map {
            freed.extend(map.superseded.iter().copied());
            inner.map = map.into_next();
            freed.append(&mut inner.superseded);
            freed.append(&mut inner.legacy_chain);
            inner.dirty.clear();
        }
        freed
    }

    /// Discard a checkpoint that will never be published: hand its fresh
    /// pids back. Nothing in memory referenced them.
    pub(crate) fn abort_checkpoint(&self, ckpt: TableCheckpoint) {
        self.free_quietly(&ckpt.fresh_pids());
    }

    /// Discard an unwritten [`PageSet`] (e.g. a resize step that failed to
    /// write).
    pub(crate) fn abort_pages(&self, set: PageSet) {
        let pids: Vec<PageId> = set.pages.iter().map(|(_, pid, _)| *pid).collect();
        self.free_quietly(&pids);
    }

    fn free_quietly(&self, pids: &[PageId]) {
        if pids.is_empty() {
            return;
        }
        if let Err(err) = self.page_store.free_many(pids, 0) {
            tracing::warn!(
                pages = pids.len(),
                error = %err,
                "cuckoo: failed to free unpublished fresh pages (reclaimed on next open)"
            );
        }
    }

    fn head_extra(&self) -> [u8; HEAD_EXTRA_BYTES] {
        let mut head_extra = [0u8; HEAD_EXTRA_BYTES];
        head_extra[0..8].copy_from_slice(&self.bucket_count.to_le_bytes());
        head_extra[8..16].copy_from_slice(&self.seed1.to_le_bytes());
        head_extra[16..24].copy_from_slice(&self.seed2.to_le_bytes());
        head_extra
    }

    /// Write the map for the table's current in-memory state right now and
    /// install it. ONLY for a table no published manifest references yet
    /// (`create`) or a standalone table (tests / tools): superseded pids are
    /// freed immediately.
    pub(crate) fn write_map_standalone(&self) -> Result<()> {
        let ckpt = self.build_checkpoint(
            PageSet {
                pages: Vec::new(),
                replaced: Vec::new(),
                len_delta: 0,
            },
            0,
        )?;
        let mut sealed = Vec::new();
        ckpt.append_sealed_pages(&mut sealed);
        if let Err(err) = self.page_store.write_sealed_page_runs(sealed) {
            self.abort_checkpoint(ckpt);
            return Err(err);
        }
        let freed = self.install_checkpoint(ckpt);
        self.free_quietly(&freed);
        Ok(())
    }

    /// Run `f` in a txn and install the result immediately (standalone use).
    fn eager<T>(&self, lsn: Lsn, f: impl FnOnce(&mut CuckooTxn<'_>) -> Result<T>) -> Result<T> {
        let _w = self.write_lock.lock();
        let mut txn = self.txn();
        let out = f(&mut txn)?;
        let set = txn.finish(lsn)?;
        let sealed: Vec<(PageId, Arc<Page>)> = set.sealed().collect();
        if let Err(err) = self.page_store.write_sealed_page_runs(sealed) {
            self.abort_pages(set);
            return Err(err);
        }
        self.install_pages(set);
        Ok(out)
    }

    /// Eager insert / overwrite for standalone tables. Errors with
    /// `Corruption("cuckoo full")` when the eviction chain is exhausted.
    pub fn put(&self, hash: Hash8, value: DedupValue, lsn: Lsn) -> Result<()> {
        if !self.eager(lsn, |txn| txn.put(hash, value))? {
            return Err(MetaDbError::Corruption(format!(
                "cuckoo eviction chain exceeded MAX_CUCKOO_CHAIN={MAX_CUCKOO_CHAIN}; \
                 load factor too high — increase bucket_count and rebuild"
            )));
        }
        Ok(())
    }

    /// Eager insert that reports saturation as `Ok(false)` instead of erroring.
    #[cfg(test)]
    pub(crate) fn put_with_metrics(
        &self,
        hash: Hash8,
        value: DedupValue,
        lsn: Lsn,
        _timings: &mut DedupPutStageTimings,
    ) -> Result<bool> {
        self.eager(lsn, |txn| txn.put(hash, value))
    }

    /// Eager batch put. Returns the hashes DROPPED on saturation (empty =
    /// all placed). A repeated hash keeps its last value.
    #[cfg(test)]
    pub(crate) fn put_many_with_metrics(
        &self,
        entries: &[CuckooPutEntry],
        lsn: Lsn,
        _timings: &mut DedupPutStageTimings,
    ) -> Result<Vec<Hash8>> {
        self.eager(lsn, |txn| {
            txn.prefetch(entries.iter().map(|e| e.hash), None)?;
            let mut last: HashMap<Hash8, DedupValue> = HashMap::new();
            let mut order = Vec::new();
            for entry in entries {
                if last.insert(entry.hash, entry.value).is_none() {
                    order.push(entry.hash);
                }
            }
            let mut dropped = Vec::new();
            for hash in order {
                if !txn.put(hash, last[&hash])? {
                    dropped.push(hash);
                }
            }
            Ok(dropped)
        })
    }

    /// Eager non-evicting overwrite-or-insert. `Ok(false)` = dropped.
    pub(crate) fn put_overwrite_atomic(
        &self,
        hash: Hash8,
        value: DedupValue,
        lsn: Lsn,
    ) -> Result<bool> {
        Ok(self.eager(lsn, |txn| txn.put_overwrite(hash, value))? != PutIfAbsentOutcome::Dropped)
    }

    /// Eager put-if-absent (never overwrites, never evicts).
    #[cfg(test)]
    pub(crate) fn put_if_absent(
        &self,
        hash: Hash8,
        value: DedupValue,
        lsn: Lsn,
    ) -> Result<PutIfAbsentOutcome> {
        self.eager(lsn, |txn| txn.put_if_absent(hash, value))
    }

    /// Eager batched put-if-absent. Tally per input entry.
    #[cfg(test)]
    pub(crate) fn put_if_absent_many_grouped(
        &self,
        entries: &[CuckooPutEntry],
        lsn: Lsn,
    ) -> Result<MigratePageStats> {
        self.eager(lsn, |txn| {
            txn.prefetch(entries.iter().map(|e| e.hash), None)?;
            let mut stats = MigratePageStats::default();
            for entry in entries {
                match txn.put_if_absent(entry.hash, entry.value)? {
                    PutIfAbsentOutcome::Inserted => stats.inserted += 1,
                    PutIfAbsentOutcome::AlreadyPresent => stats.already_present += 1,
                    PutIfAbsentOutcome::Dropped => stats.dropped += 1,
                }
            }
            Ok(stats)
        })
    }

    /// Live entries on page `page_idx` (empty when unallocated). Read under
    /// the page's shard lock.
    pub(crate) fn page_entries(&self, page_idx: usize) -> Result<Vec<(Hash8, DedupValue)>> {
        let Some(page) = self.load_data_page_for_read(page_idx)? else {
            return Ok(Vec::new());
        };
        let bitmap = read_bitmap(&page);
        Ok((0..SLOTS_PER_PAGE)
            .filter(|slot| bitmap & (1u128 << slot) != 0)
            .map(|slot| read_slot(&page, slot))
            .collect())
    }

    /// Eagerly copy every live entry of OLD page `old_page_idx` into `new`
    /// (put-if-absent). Standalone helper; the database walker batches whole
    /// steps through one txn instead (`DedupIndex::migrate_step`).
    #[cfg(test)]
    pub(crate) fn migrate_page_into(
        &self,
        new: &CuckooHash,
        old_page_idx: usize,
        lsn: Lsn,
    ) -> Result<MigratePageStats> {
        let entries: Vec<CuckooPutEntry> = self
            .page_entries(old_page_idx)?
            .into_iter()
            .map(|(hash, value)| CuckooPutEntry { hash, value })
            .collect();
        new.put_if_absent_many_grouped(&entries, lsn)
    }

    /// Eager delete. Returns `true` iff a matching slot was cleared, so the
    /// caller can gate L0 / L1 maintenance on a real removal.
    pub fn delete(&self, hash: &Hash8, lsn: Lsn) -> Result<bool> {
        self.eager(lsn, |txn| txn.delete(hash))
    }

    /// Iterate every live `(hash, value)` pair. Order is page-index
    /// then bucket then slot (deterministic but not lexicographic on
    /// hash). Used by the verifier and offline tools.
    pub fn iter(&self) -> Result<Vec<(Hash8, DedupValue)>> {
        let mut out = Vec::new();
        self.for_each(|hash, value| {
            out.push((hash, value));
            Ok(())
        })?;
        Ok(out)
    }

    /// Streaming walk over every live `(hash, value)` pair without
    /// materialising the result vec. The L0 rebuild path uses this
    /// so a 10 M-entry dedup index doesn't allocate ~600 MiB of
    /// `(Hash8, DedupValue)` tuples just to extract the
    /// fingerprints.
    pub fn for_each<F>(&self, mut visit: F) -> Result<()>
    where
        F: FnMut(Hash8, DedupValue) -> Result<()>,
    {
        (0..self.walk_batches()).try_for_each(|batch| self.visit_batch(batch, &mut visit))
    }

    /// [`Self::for_each`] on up to `threads` threads, `visit` called
    /// concurrently and in no order. For the walks a restart waits on: read one
    /// page at a time, the 2.3 M pages of a 64 M-bucket table took 3 minutes on
    /// nvme-box.
    pub(crate) fn for_each_parallel<F>(&self, threads: usize, visit: F) -> Result<()>
    where
        F: Fn(Hash8, DedupValue) -> Result<()> + Sync,
    {
        crate::par::for_each_index(threads, self.walk_batches(), |batch| {
            self.visit_batch(batch, &mut |hash, value| visit(hash, value))
        })
    }

    /// Number of batches a full walk of the page table takes.
    pub(crate) fn walk_batches(&self) -> usize {
        self.page_count().div_ceil(WALK_BATCH_PAGES)
    }

    /// Visit the live pairs of walk batch `batch` ([`WALK_BATCH_PAGES`]
    /// consecutive table entries), read as one request. The pages' shard locks
    /// are held across the read, as [`Self::load_data_page_for_read`] does for
    /// one page: the batch covers distinct locks, taken in ascending order, and
    /// nothing else ever holds two of them.
    pub(crate) fn visit_batch(
        &self,
        batch: usize,
        visit: &mut impl FnMut(Hash8, DedupValue) -> Result<()>,
    ) -> Result<()> {
        self.visit_batch_read_by(batch, |pids| self.page_cache.get_many(pids), visit)
    }

    /// [`Self::visit_batch`] past the page cache, for the background laps: the
    /// index is larger than what they may push out of it.
    pub(crate) fn visit_batch_uncached(
        &self,
        batch: usize,
        visit: &mut impl FnMut(Hash8, DedupValue) -> Result<()>,
    ) -> Result<()> {
        self.visit_batch_read_by(batch, |pids| self.page_cache.get_many_bypass(pids), visit)
    }

    fn visit_batch_read_by<P: std::borrow::Borrow<Page>>(
        &self,
        batch: usize,
        read_pages: impl Fn(&[PageId]) -> Result<Vec<P>>,
        visit: &mut impl FnMut(Hash8, DedupValue) -> Result<()>,
    ) -> Result<()> {
        const { assert!(BUCKET_LOCK_SHARDS % WALK_BATCH_PAGES == 0) };
        let start = batch * WALK_BATCH_PAGES;
        let pages = {
            let _shards: Vec<_> = (start..start + WALK_BATCH_PAGES)
                .map(|idx| self.bucket_locks[idx & (BUCKET_LOCK_SHARDS - 1)].lock())
                .collect();
            let pids: Vec<PageId> = {
                let inner = self.inner.lock();
                let table = &inner.page_table;
                let end = (start + WALK_BATCH_PAGES).min(table.len());
                table.get(start..end).unwrap_or(&[]).iter().copied().filter(|&pid| pid != 0).collect()
            };
            read_pages(&pids)?
        };
        for page in &pages {
            let page = page.borrow();
            let bitmap = read_bitmap(page);
            for slot in 0..SLOTS_PER_PAGE {
                if bitmap & (1u128 << slot) != 0 {
                    let (h, v) = read_slot(page, slot);
                    visit(h, v)?;
                }
            }
        }
        Ok(())
    }

    /// Resumable, bounded variant of [`Self::for_each`]: collect up to `limit`
    /// live `(hash, value)` pairs starting at the cursor `(page_idx, slot)`,
    /// returning the entries plus the cursor to resume from next call and a
    /// `wrapped` flag that is true when the walk reached the end of the page
    /// table (a full pass completed; the returned cursor is `(0, 0)`).
    ///
    /// O(`limit`) — does NOT materialise the whole index, so a background sweep
    /// can lap a multi-billion-entry dedup index in bounded per-call steps where
    /// [`Self::iter`] would allocate hundreds of GiB. A single call walks a
    /// contiguous run of pages and stops at either `limit` entries or the end of
    /// the table, whichever comes first (so it never laps more than once per
    /// call). Callers must not rely on exactly-once visitation, which is correct
    /// for the orphan-reclaim sweep (its safety is the Gate-2 confirm scan +
    /// guarded delete, not scan completeness).
    pub fn scan_from(
        &self,
        page_idx: usize,
        slot: usize,
        limit: usize,
    ) -> Result<(Vec<(Hash8, DedupValue)>, usize, usize, bool)> {
        let n = { self.inner.lock().page_table.len() };
        let mut out = Vec::new();
        if n == 0 || limit == 0 {
            return Ok((out, 0, 0, true));
        }
        // Out-of-range cursor (e.g. the table shrank since last call) → restart.
        let mut pi = if page_idx >= n { 0 } else { page_idx };
        let mut sl = if page_idx >= n {
            0
        } else {
            slot.min(SLOTS_PER_PAGE)
        };
        loop {
            if let Some(page) = self.load_data_page_for_read(pi)? {
                let bitmap = read_bitmap(&page);
                while sl < SLOTS_PER_PAGE {
                    if bitmap & (1u128 << sl) != 0 {
                        out.push(read_slot(&page, sl));
                        if out.len() >= limit {
                            // Resume after this slot; normalise a page overflow.
                            sl += 1;
                            if sl >= SLOTS_PER_PAGE {
                                pi += 1;
                                sl = 0;
                            }
                            let wrapped = pi >= n;
                            return Ok((out, if wrapped { 0 } else { pi }, sl, wrapped));
                        }
                    }
                    sl += 1;
                }
            }
            // Page exhausted → advance. End of table ⇒ wrapped, resume at (0,0).
            pi += 1;
            sl = 0;
            if pi >= n {
                return Ok((out, 0, 0, true));
            }
        }
    }

    /// Recompute `approx_len` from the current state. O(N).
    pub fn recount(&self) -> Result<u64> {
        let mut count = 0u64;
        let page_count = { self.inner.lock().page_table.len() };
        for page_idx in 0..page_count {
            if let Some(page) = self.load_data_page_for_read(page_idx)? {
                count += read_bitmap(&page).count_ones() as u64;
            }
        }
        self.set_len(count);
        Ok(count)
    }

    /// Walk every allocated data page id (used by verifier).
    pub fn data_page_ids(&self) -> Vec<PageId> {
        let inner = self.inner.lock();
        inner
            .page_table
            .iter()
            .copied()
            .filter(|&pid| pid != 0)
            .collect()
    }

    /// Highest page id this index physically references (map / legacy chain,
    /// data pages, and pids awaiting release after the next publish).
    pub fn max_referenced_page_id(&self) -> PageId {
        self.referenced_page_ids().into_iter().max().unwrap_or(0)
    }

    /// Every page id this index physically references — the page map (or the
    /// legacy meta chain), every allocated data page, and every pid replaced
    /// in memory but still named by the published manifest. The device-path
    /// open reconciles the persisted free-list bitmap against this set so a
    /// page the dedup index points at is never re-handed-out by `allocate()`;
    /// `finish_swap` frees exactly this set. Each physical page appears once.
    pub fn referenced_page_ids(&self) -> Vec<PageId> {
        let inner = self.inner.lock();
        let mut pids: Vec<PageId> = inner.map.referenced_pids();
        pids.extend(inner.legacy_chain.iter().copied());
        pids.extend(inner.page_table.iter().copied().filter(|&pid| pid != 0));
        pids.extend(inner.superseded.iter().copied());
        pids.sort_unstable();
        pids.dedup();
        pids
    }

    // ---- private ---------------------------------------------------

    fn candidate_buckets(&self, hash: &Hash8) -> (u64, u64) {
        let h1 = xxh3_64_with_seed(hash, self.seed1);
        let h2 = xxh3_64_with_seed(hash, self.seed2);
        let b1 = h1 % self.bucket_count;
        let b2 = h2 % self.bucket_count;
        (b1, b2)
    }

    fn alternate_bucket_for_page(&self, hash: &Hash8, current_page: usize) -> u64 {
        let (b1, b2) = self.candidate_buckets(hash);
        let b1_page = bucket_offset(b1).0;
        let b2_page = bucket_offset(b2).0;
        if current_page == b1_page && current_page != b2_page {
            b2
        } else if current_page == b2_page && current_page != b1_page {
            b1
        } else {
            b1
        }
    }

    /// Load the data page backing `page_idx` for a lookup or scan, under the
    /// page's shard lock so it cannot interleave with an install's
    /// `page_table` swap (see the module doc). Returns `None` when no page is
    /// allocated for `page_idx` yet.
    fn load_data_page_for_read(&self, page_idx: usize) -> Result<Option<Arc<Page>>> {
        let _shard = self.bucket_locks[page_idx & (BUCKET_LOCK_SHARDS - 1)].lock();
        let pid = {
            let inner = self.inner.lock();
            inner.page_table.get(page_idx).copied().unwrap_or(0)
        };
        if pid == 0 {
            return Ok(None);
        }
        self.page_cache.get(pid).map(Some)
    }

    fn read_bucket_for(&self, hash: &Hash8, bucket_id: u64) -> Result<Option<DedupValue>> {
        let (page_idx, bucket_in_page) = bucket_offset(bucket_id);
        let Some(page) = self.load_data_page_for_read(page_idx)? else {
            return Ok(None);
        };
        let bitmap = read_bitmap(&page);
        let start = bucket_in_page * ENTRIES_PER_BUCKET;
        for offset in 0..SLOTS_PER_PAGE {
            let slot = (start + offset) % SLOTS_PER_PAGE;
            if bitmap & (1u128 << slot) != 0 {
                let (stored_hash, value) = read_slot(&page, slot);
                if &stored_hash == hash {
                    return Ok(Some(value));
                }
            }
        }
        Ok(None)
    }
}

fn bump(len: &mut u64, delta: i64) {
    if delta >= 0 {
        *len = len.saturating_add(delta as u64);
    } else {
        *len = len.saturating_sub(delta.unsigned_abs());
    }
}

#[inline]
fn bucket_offset(bucket_id: u64) -> (usize, usize) {
    let id = bucket_id as usize;
    (id / BUCKETS_PER_PAGE, id % BUCKETS_PER_PAGE)
}

#[inline]
fn read_bitmap(page: &Page) -> u128 {
    let payload = page.payload();
    u128::from_le_bytes(payload[0..PRESENCE_BITMAP_BYTES].try_into().unwrap())
}

#[inline]
fn write_bitmap(page: &mut Page, bitmap: u128) {
    let payload = page.payload_mut();
    payload[0..PRESENCE_BITMAP_BYTES].copy_from_slice(&bitmap.to_le_bytes());
}

#[inline]
fn slot_offset(slot: usize) -> usize {
    PRESENCE_BITMAP_BYTES + slot * ENTRY_BYTES
}

#[inline]
fn read_slot(page: &Page, slot: usize) -> (Hash8, DedupValue) {
    let off = slot_offset(slot);
    let payload = page.payload();
    let mut hash = [0u8; 8];
    hash.copy_from_slice(&payload[off..off + HASH_SIZE]);
    let mut value = [0u8; DEDUP_VALUE_SIZE];
    value.copy_from_slice(&payload[off + HASH_SIZE..off + HASH_SIZE + DEDUP_VALUE_SIZE]);
    (hash, DedupValue(value))
}

/// Page-associative slot lookup on a loaded page: scan every live slot (not
/// just one 4-slot sub-bucket) for `hash`, mirroring `read_bucket_for` /
/// `get`, returning the slot index if present.
fn find_slot_in_loaded_page(page: &Page, bitmap: u128, hash: &Hash8) -> Option<usize> {
    for slot in 0..SLOTS_PER_PAGE {
        if bitmap & (1u128 << slot) != 0 {
            let (stored, _) = read_slot(page, slot);
            if &stored == hash {
                return Some(slot);
            }
        }
    }
    None
}

fn first_empty_slot_in_loaded_page(bitmap: &u128, bucket_in_page: usize) -> Option<usize> {
    let start = bucket_in_page * ENTRIES_PER_BUCKET;
    for offset in 0..SLOTS_PER_PAGE {
        let slot = (start + offset) % SLOTS_PER_PAGE;
        if *bitmap & (1u128 << slot) == 0 {
            return Some(slot);
        }
    }
    None
}

#[inline]
fn write_slot(page: &mut Page, slot: usize, hash: &Hash8, value: &DedupValue) {
    let off = slot_offset(slot);
    let payload = page.payload_mut();
    payload[off..off + HASH_SIZE].copy_from_slice(hash);
    payload[off + HASH_SIZE..off + HASH_SIZE + DEDUP_VALUE_SIZE].copy_from_slice(value.as_bytes());
}

#[inline]
fn clear_slot(page: &mut Page, slot: usize) {
    let off = slot_offset(slot);
    let payload = page.payload_mut();
    payload[off..off + ENTRY_BYTES].fill(0);
}

fn new_data_page() -> Page {
    Page::new(PageHeader {
        page_type: PageType::CuckooData,
        version: crate::page::PAGE_VERSION,
        key_count: DATA_KEY_COUNT_MARKER,
        flags: 0,
        generation: 0,
        birth_lsn: 0,
    })
}

#[cfg(test)]
mod tests;
