//! 4 KiB page format, CRC'd, version-stamped.
//!
//! Every persistent structure in metadb is built out of these 4 KiB pages:
//! B+tree leaves and internal nodes, LSM SST data pages, free-list nodes,
//! and manifest slots. Unifying them behind one header lets
//! [`metadb-verify`](../../docs/TESTING.md) check integrity without having
//! to know each type's internals.
//!
//! # Layout
//!
//! ```text
//! offset  size  field
//! ------  ----  ----------------------------------------------
//!   0     4     magic = "ONXP" (little-endian 0x504E584F)
//!   4     1     page_type (see [`PageType`])
//!   5     1     version = 1
//!   6     2     key_count (interpretation per page_type)
//!   8     4     crc32c (zeroed during computation)
//!  12     4     flags (reserved)
//!  16     8     generation (LSN at which the page was written)
//!  24     4     refcount (number of parents pointing to this page)
//!  28     4     reserved
//!  32    32     page-type-specific header
//!  64  4032     payload
//! ```
//!
//! The CRC is computed over the whole 4 KiB buffer with the four CRC bytes
//! zeroed during the hash. This way we can verify the header plus every
//! byte of payload with one pass and one field; we don't have to remember
//! "which bytes are covered" per page type.

use std::mem::ManuallyDrop;

use crate::config::PAGE_SIZE;
use crate::error::{MetaDbError, Result};
use crate::types::{Lsn, PageId};

pub mod pool;
pub use pool::{
    DEFAULT_PAGE_POOL_MAX_FREE_BYTES, PagePoolStats, page_pool_enabled, page_pool_stats,
    set_page_pool_enabled, set_page_pool_max_free_bytes,
};

/// Size of the shared page header, in bytes.
pub const PAGE_HEADER_SIZE: usize = 64;

/// Size of the payload area after the header, in bytes.
pub const PAGE_PAYLOAD_SIZE: usize = PAGE_SIZE - PAGE_HEADER_SIZE;

/// Size of the page-type-specific sub-header inside the shared header.
pub const TYPE_HEADER_SIZE: usize = 32;

/// `"ONXP"` ASCII, read little-endian as a `u32`.
const PAGE_MAGIC: u32 = 0x504E_584F;

/// Page-format version. Bumped on any breaking layout change.
pub const PAGE_VERSION: u8 = 1;

// Header field offsets. Kept `pub(crate)` so on-disk-format tests can poke
// specific bytes.
pub(crate) const OFF_MAGIC: usize = 0;
pub(crate) const OFF_PAGE_TYPE: usize = 4;
pub(crate) const OFF_VERSION: usize = 5;
pub(crate) const OFF_KEY_COUNT: usize = 6;
pub(crate) const OFF_CRC: usize = 8;
pub(crate) const OFF_FLAGS: usize = 12;
pub(crate) const OFF_GENERATION: usize = 16;
// `birth_lsn` (8B) occupies the former header `refcount` slot (24..28)
// plus the formerly-reserved span (28..32). It is the immutable birth-LSN of an
// L2P page version (BFG birth tracking analogue): stamped once at page-version
// creation, never mutated. `generation` (offset 16) is left untouched and keeps
// serving the WAL/COW idempotency guards.
pub(crate) const OFF_BIRTH: usize = 24;
pub(crate) const OFF_TYPE_HEADER: usize = 32;

// Compile-time layout guards. If any of these fail, the page header has
// been reshuffled and the codec needs a fresh round of review.
const _: () = {
    assert!(PAGE_SIZE == 4096);
    assert!(PAGE_HEADER_SIZE == 64);
    assert!(PAGE_PAYLOAD_SIZE == PAGE_SIZE - PAGE_HEADER_SIZE);
    assert!(TYPE_HEADER_SIZE == 32);
    assert!(OFF_MAGIC < OFF_PAGE_TYPE);
    assert!(OFF_PAGE_TYPE < OFF_VERSION);
    assert!(OFF_VERSION < OFF_KEY_COUNT);
    assert!(OFF_KEY_COUNT < OFF_CRC);
    assert!(OFF_CRC < OFF_FLAGS);
    assert!(OFF_FLAGS < OFF_GENERATION);
    assert!(OFF_GENERATION < OFF_BIRTH);
    assert!(OFF_BIRTH + 8 == OFF_TYPE_HEADER);
    assert!(OFF_TYPE_HEADER + TYPE_HEADER_SIZE == PAGE_HEADER_SIZE);
};

/// Discriminator for every kind of page that can live in the page file.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PageType {
    /// Free page available for allocation.
    Free = 0,
    /// B+tree leaf node for an L2P partition.
    L2pLeaf = 1,
    /// B+tree internal node for an L2P partition.
    L2pInternal = 2,
    /// Sequence of sorted fixed-size records in an LSM SST, or the SST's
    /// header / bloom pages (all share the same page type; the content
    /// is disambiguated by position within the SST run).
    LsmData = 3,
    /// Chunk of the persisted free-list chain.
    FreeListNode = 4,
    /// One slot of the double-buffered manifest.
    Manifest = 5,
    /// Per-snapshot page holding the pinned shard-root vector.
    SnapshotRoots = 6,
    /// Page in the chained list of SST handles for one LSM level.
    LsmLevels = 7,
    /// Paged L2P leaf: 128 × 28 B entries plus a 128-bit presence bitmap.
    PagedLeaf = 8,
    /// Paged L2P index: 256 × 8 B child page pointers with a level byte in
    /// the type-header. Forms the upper 1..=4 levels of the paged radix tree.
    PagedIndex = 9,
    /// Refcount paged-array data page: 336 × 12 B (rc + birth_lsn) entries.
    /// `generation` in the shared header doubles as `last_applied_lsn` for
    /// replay-skip (refcount apply is not idempotent).
    RefcountArray = 10,
    // PageType discriminant 11 (`DedupReverseArray`) is retired as of
    // schema v9. Do not reuse: an older on-disk page that survives the
    // manifest-version reject would otherwise decode as a different
    // type.
    /// On-disk cuckoo hash data page for dedup_index. Layout is driven
    /// by [`crate::dedup::cuckoo`] constants (`BUCKETS_PER_PAGE`,
    /// `ENTRY_BYTES`, `PRESENCE_BITMAP_BYTES`); for the 8-byte hash
    /// schema this is 28 buckets × 4 entries × 36 B (Hash8 +
    /// DedupValue) plus a 16 B presence bitmap.
    /// Disambiguated from the cuckoo *meta* page by `key_count`
    /// (data pages set 0; the meta page sets `0xFFFF`).
    CuckooData = 12,
    /// Per-volume dead-list segment: append-only chain of
    /// `(pba, birth_lsn, death_lsn)` triples emitted by L2P overwrites.
    /// First page of a segment carries a 40 B header at payload offset 0
    /// (magic "DEDS" + record_count + min/max lsn + prev_seg_pid + page_count);
    /// continuation pages within the same segment-run are all records.
    /// Layout owned by [`crate::deadlist`].
    DeadListSegment = 13,
    /// Per-clone page-livelist segment (BFG): append-only
    /// chain of `(pid, birth_lsn, event_lsn, kind: ALLOC|FREE)` records
    /// logging the lifecycle of a clone's clone-private L2P pages
    /// (`birth_lsn > branched_at_lsn`). Same segment shape as
    /// [`DeadListSegment`] but a distinct magic ("LIVS") + an ALLOC/FREE
    /// kind byte per record. Layout owned by [`crate::livelist`].
    LiveListSegment = 14,
    /// Page in a manifest catalog chain: the COW byte-stream chain that holds
    /// the volume catalog or the snapshot table out-of-line so neither is
    /// capped by the single manifest page. Layout (16 B chain header +
    /// catalog bytes) owned by [`crate::manifest::catalog`]; the chain kind
    /// (volumes vs snapshots) is recorded in `key_count`.
    ManifestCatalog = 15,
    /// Immutable page in a bounded refcount delta run. Records are sorted by
    /// PBA and carry a signed delta plus the last LSN contributing to that
    /// delta. Layout is owned by [`crate::refcount::delta_run`].
    RefcountDeltaRun = 16,
    /// COW page in a refcount shard's durable delta-run segment DIRECTORY (v27).
    /// Lists one descriptor per un-condensed segment (bfg, covered LSN range,
    /// record count, data-page ids). Layout is owned by
    /// [`crate::refcount::segment_dir`].
    RefcountSegmentDir = 17,
    /// Root or interior node of a COW page map ([`crate::page_map`]): the
    /// `page_idx -> PageId` table of the dedup cuckoo and of each refcount
    /// shard's array. Rewritten into fresh page ids on every change (never in
    /// place); `key_count` is the node level, or `ROOT_MARKER` for the root.
    PageMap = 18,
}

impl PageType {
    /// Decode a raw byte into a `PageType`, failing on unknown values.
    pub fn from_u8(v: u8) -> Result<Self> {
        Ok(match v {
            0 => Self::Free,
            1 => Self::L2pLeaf,
            2 => Self::L2pInternal,
            3 => Self::LsmData,
            4 => Self::FreeListNode,
            5 => Self::Manifest,
            6 => Self::SnapshotRoots,
            7 => Self::LsmLevels,
            8 => Self::PagedLeaf,
            9 => Self::PagedIndex,
            10 => Self::RefcountArray,
            12 => Self::CuckooData,
            13 => Self::DeadListSegment,
            14 => Self::LiveListSegment,
            15 => Self::ManifestCatalog,
            16 => Self::RefcountDeltaRun,
            17 => Self::RefcountSegmentDir,
            18 => Self::PageMap,
            _ => return Err(MetaDbError::UnknownPageType(v)),
        })
    }
}

/// Decoded header of a [`Page`].
#[derive(Copy, Clone, Debug)]
pub struct PageHeader {
    pub page_type: PageType,
    pub version: u8,
    pub key_count: u16,
    pub flags: u32,
    pub generation: Lsn,
    /// Immutable birth-LSN of this page version (BFG birth tracking analogue):
    /// the LSN at which this exact version was created. Stamped once and
    /// never mutated. Meaningful for L2P paged pages; carries an incidental
    /// value for other page types (ignored). Replaces the old header
    /// `refcount` field.
    pub birth_lsn: Lsn,
}

impl PageHeader {
    /// Header for a freshly-written page of `page_type`, stamped with the
    /// LSN at which it will become visible. `birth_lsn` defaults to the same
    /// `generation` — a freshly built page's birth is its creating LSN.
    pub fn new(page_type: PageType, generation: Lsn) -> Self {
        Self {
            page_type,
            version: PAGE_VERSION,
            key_count: 0,
            flags: 0,
            generation,
            birth_lsn: generation,
        }
    }
}

/// Owned 4 KiB page.
///
/// The buffer lives on the heap so `Page` values are cheap to move around. It
/// comes from, and goes back to, the process-wide [`pool`]: every constructor
/// overwrites all 4096 bytes of a recycled buffer, and `Drop` hands the buffer
/// back instead of freeing it. See [`pool`] for why a 4 KiB heap buffer is
/// allocator churn at the scale metadb uses pages.
pub struct Page {
    // `ManuallyDrop` so `Drop` can move the buffer out to the pool.
    bytes: ManuallyDrop<pool::PageBytes>,
}

impl Clone for Page {
    fn clone(&self) -> Self {
        let bytes = match pool::take() {
            Some(mut buf) => {
                buf.copy_from_slice(&self.bytes[..]);
                buf
            }
            None => pool::PageBytes::clone(&self.bytes),
        };
        Self {
            bytes: ManuallyDrop::new(bytes),
        }
    }
}

impl Drop for Page {
    fn drop(&mut self) {
        // SAFETY: this is the last use of `bytes`; `ManuallyDrop` keeps the
        // field from being dropped again after this body returns.
        let bytes = unsafe { ManuallyDrop::take(&mut self.bytes) };
        pool::release(bytes);
    }
}

impl std::fmt::Debug for Page {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Page")
            .field("header", &self.header().ok())
            .finish()
    }
}

impl Page {
    /// All-zero page. Not a valid on-disk page until [`seal`](Self::seal).
    pub fn zeroed() -> Self {
        let bytes = match pool::take() {
            Some(mut buf) => {
                buf.fill(0);
                buf
            }
            None => Box::new([0u8; PAGE_SIZE]),
        };
        Self {
            bytes: ManuallyDrop::new(bytes),
        }
    }

    /// Build a page directly from raw bytes. Intended for recovery and
    /// fuzzing paths that need to inspect arbitrary on-disk images.
    #[doc(hidden)]
    pub fn from_raw_bytes(bytes: [u8; PAGE_SIZE]) -> Self {
        let bytes = match pool::take() {
            Some(mut buf) => {
                *buf = bytes;
                buf
            }
            None => Box::new(bytes),
        };
        Self {
            bytes: ManuallyDrop::new(bytes),
        }
    }

    /// Create a page initialized with `header`. Not yet sealed — the caller
    /// is expected to populate the payload, then call `seal()` before
    /// writing to disk.
    pub fn new(header: PageHeader) -> Self {
        let mut page = Self::zeroed();
        page.write_header(&header);
        page
    }

    /// Raw underlying bytes.
    pub fn bytes(&self) -> &[u8; PAGE_SIZE] {
        &self.bytes
    }

    /// Raw underlying bytes, mutable.
    pub fn bytes_mut(&mut self) -> &mut [u8; PAGE_SIZE] {
        &mut self.bytes
    }

    /// Decode the page header. Returns an error if the magic or version
    /// bytes are unexpected; does *not* verify the CRC. Use
    /// [`verify`](Self::verify) for full integrity checking when you have a
    /// `page_id` for error reporting.
    pub fn header(&self) -> Result<PageHeader> {
        let b = &self.bytes[..];
        let magic = u32_le(b, OFF_MAGIC);
        if magic != PAGE_MAGIC {
            return Err(MetaDbError::PageMagicMismatch {
                page_id: 0,
                found: magic,
            });
        }
        let version = b[OFF_VERSION];
        if version != PAGE_VERSION {
            return Err(MetaDbError::PageVersionUnsupported {
                page_id: 0,
                version,
            });
        }
        Ok(PageHeader {
            page_type: PageType::from_u8(b[OFF_PAGE_TYPE])?,
            version,
            key_count: u16_le(b, OFF_KEY_COUNT),
            flags: u32_le(b, OFF_FLAGS),
            generation: u64_le(b, OFF_GENERATION),
            birth_lsn: u64_le(b, OFF_BIRTH),
        })
    }

    /// Overwrite the page header fields. The CRC is not recomputed until
    /// [`seal`](Self::seal) is called.
    pub fn write_header(&mut self, h: &PageHeader) {
        let b = &mut self.bytes[..];
        put_u32_le(b, OFF_MAGIC, PAGE_MAGIC);
        b[OFF_PAGE_TYPE] = h.page_type as u8;
        b[OFF_VERSION] = PAGE_VERSION;
        put_u16_le(b, OFF_KEY_COUNT, h.key_count);
        put_u32_le(b, OFF_FLAGS, h.flags);
        put_u64_le(b, OFF_GENERATION, h.generation);
        put_u64_le(b, OFF_BIRTH, h.birth_lsn);
        // OFF_CRC handled by `seal`.
    }

    /// Read-only view of the 32-byte page-type-specific sub-header.
    pub fn type_header(&self) -> &[u8; TYPE_HEADER_SIZE] {
        (&self.bytes[OFF_TYPE_HEADER..OFF_TYPE_HEADER + TYPE_HEADER_SIZE])
            .try_into()
            .unwrap()
    }

    /// Mutable view of the 32-byte page-type-specific sub-header.
    pub fn type_header_mut(&mut self) -> &mut [u8; TYPE_HEADER_SIZE] {
        (&mut self.bytes[OFF_TYPE_HEADER..OFF_TYPE_HEADER + TYPE_HEADER_SIZE])
            .try_into()
            .unwrap()
    }

    /// Read-only view of the payload.
    pub fn payload(&self) -> &[u8; PAGE_PAYLOAD_SIZE] {
        (&self.bytes[PAGE_HEADER_SIZE..]).try_into().unwrap()
    }

    /// Mutable view of the payload.
    pub fn payload_mut(&mut self) -> &mut [u8; PAGE_PAYLOAD_SIZE] {
        (&mut self.bytes[PAGE_HEADER_SIZE..]).try_into().unwrap()
    }

    /// Current `key_count` from the header.
    pub fn key_count(&self) -> u16 {
        u16_le(&self.bytes[..], OFF_KEY_COUNT)
    }

    /// Overwrite `key_count`.  Does not reseal.
    pub fn set_key_count(&mut self, n: u16) {
        put_u16_le(&mut self.bytes[..], OFF_KEY_COUNT, n);
    }

    /// Current `generation` (LSN) from the header.
    pub fn generation(&self) -> Lsn {
        u64_le(&self.bytes[..], OFF_GENERATION)
    }

    /// Current header flags.
    pub fn flags(&self) -> u32 {
        u32_le(&self.bytes[..], OFF_FLAGS)
    }

    /// Overwrite header flags. Does not reseal.
    pub fn set_flags(&mut self, flags: u32) {
        put_u32_le(&mut self.bytes[..], OFF_FLAGS, flags);
    }

    /// Overwrite `generation`. Does not reseal.
    pub fn set_generation(&mut self, lsn: Lsn) {
        put_u64_le(&mut self.bytes[..], OFF_GENERATION, lsn);
    }

    /// Current `birth_lsn` (immutable birth-LSN) from the header.
    pub fn birth_lsn(&self) -> Lsn {
        u64_le(&self.bytes[..], OFF_BIRTH)
    }

    /// Stamp `birth_lsn`. Must be called exactly once, when the page
    /// *version* is created (alloc / clone / cow); never on in-place
    /// modify. Does not reseal.
    pub fn set_birth_lsn(&mut self, lsn: Lsn) {
        put_u64_le(&mut self.bytes[..], OFF_BIRTH, lsn);
    }

    /// Compute the CRC32C over the page buffer with the CRC field zeroed.
    /// Pure; does not mutate the page.
    pub fn compute_crc(&self) -> u32 {
        let b = &self.bytes[..];
        let mut c: u32 = 0;
        c = crc32c::crc32c_append(c, &b[..OFF_CRC]);
        c = crc32c::crc32c_append(c, &[0u8; 4]);
        c = crc32c::crc32c_append(c, &b[OFF_CRC + 4..]);
        c
    }

    /// Write the CRC into the header, making the page ready for on-disk
    /// storage. Must be the final mutation before a disk write.
    pub fn seal(&mut self) {
        let crc = self.compute_crc();
        put_u32_le(&mut self.bytes[..], OFF_CRC, crc);
    }

    /// Full integrity check: magic, version, then CRC32C. `page_id` is used
    /// only to enrich the error; it is not otherwise consulted.
    pub fn verify(&self, page_id: PageId) -> Result<()> {
        let b = &self.bytes[..];
        let magic = u32_le(b, OFF_MAGIC);
        if magic != PAGE_MAGIC {
            return Err(MetaDbError::PageMagicMismatch {
                page_id,
                found: magic,
            });
        }
        let version = b[OFF_VERSION];
        if version != PAGE_VERSION {
            return Err(MetaDbError::PageVersionUnsupported { page_id, version });
        }
        let stored = u32_le(b, OFF_CRC);
        let computed = self.compute_crc();
        if stored != computed {
            return Err(MetaDbError::PageChecksumMismatch {
                page_id,
                expected: stored,
                actual: computed,
            });
        }
        Ok(())
    }
}

// -------- little-endian byte helpers ---------------------------------------

#[inline]
fn u16_le(b: &[u8], off: usize) -> u16 {
    u16::from_le_bytes(b[off..off + 2].try_into().unwrap())
}

#[inline]
fn u32_le(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(b[off..off + 4].try_into().unwrap())
}

#[inline]
fn u64_le(b: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(b[off..off + 8].try_into().unwrap())
}

#[inline]
fn put_u16_le(b: &mut [u8], off: usize, v: u16) {
    b[off..off + 2].copy_from_slice(&v.to_le_bytes());
}

#[inline]
fn put_u32_le(b: &mut [u8], off: usize, v: u32) {
    b[off..off + 4].copy_from_slice(&v.to_le_bytes());
}

#[inline]
fn put_u64_le(b: &mut [u8], off: usize, v: u64) {
    b[off..off + 8].copy_from_slice(&v.to_le_bytes());
}

#[cfg(test)]
mod tests;
