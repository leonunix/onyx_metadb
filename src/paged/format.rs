//! Paged L2P page formats: leaf (level 0) + index (level 1..=4).
//!
//! Onyx's L2P maps u64 LBA → [`L2pValue`]. Keys are dense, so the LBA itself is
//! the path through a radix tree: no key is stored or compared.
//!
//! ```text
//! local LBA ──► slot at level 1 = (lba >>  7) & 0xFF      (128 LBAs per slot)
//!               slot at level 2 = (lba >> 15) & 0xFF
//!               slot at level 3 = (lba >> 23) & 0xFF
//!               slot at level 4 = (lba >> 31) & 0xFF
//! ```
//!
//! The tree of one shard is indexed by the shard's own dense numbering of its
//! LBAs ("local" keys, [`L2pKeys`]), so its index pages fill up.
//!
//! # Leaf page
//!
//! A leaf covers 1, 2 or 4 neighbouring slots of its parent (128, 256 or 512
//! LBAs), aligned to its size, and all of them point to it. Both are fixed for
//! as long as the page is in the tree: a page id never comes to stand for other
//! LBAs. The contents are described in [`crate::paged::leaf`].
//!
//! ```text
//!   [  0.. 64]  shared page header (type = PagedLeaf)
//!                 - type_header[0]   level = 0
//!                 - type_header[1]   log2 of the number of slots, 0..=2
//!                 - key_count        number of mapped LBAs, never 0
//!   [ 64..4096] runs, see `leaf`
//! ```
//!
//! # Index page
//!
//! ```text
//!   [ 0.. 64]  shared page header (type = PagedIndex)
//!               - type_header[0]     level 1..=MAX_INDEX_LEVEL
//!               - type_header[2..4]  shard, u16 BE
//!               - type_header[4..6]  number of shards, u16 BE
//!               - key_count          number of non-null child slots
//!   [64..2112] 256 child pointers (u64 LE); NULL_PAGE: nothing mapped there
//!   [2112..]   zero
//! ```
//!
//! The root is always an index page, also of an empty tree: it tells whose keys
//! the tree holds.
//!
//! # Addressable range, per shard
//!
//! - level 1 index: 256 × 128 = 32 K LBAs        (128 MiB)
//! - level 2 index: 256² × 128 = 8 M LBAs        (32 GiB)
//! - level 3 index: 256³ × 128 = 2 G LBAs        (8 TiB)
//! - level 4 index: 256⁴ × 128 = 512 G LBAs      (2 PiB)

use std::ops::Range;

use crate::config::PAGE_SIZE;
use crate::error::{MetaDbError, Result};
use crate::page::{PAGE_HEADER_SIZE, PAGE_PAYLOAD_SIZE, Page, PageHeader, PageType};
use crate::paged::leaf::{self, Mapping, Reader};
use crate::shard_keys::ShardKeys;
use crate::types::{Lsn, NULL_PAGE, PageId};

/// LBAs are dealt out to the L2P shards 512 at a time: as many as the largest
/// leaf covers.
pub type L2pKeys = ShardKeys<GROUP_SHIFT>;

/// Bytes per logical L2P value. The first 28 bytes embed Onyx's
/// `BlockmapValue` (see `head_pba` contract below). The next 8 bytes
/// are a big-endian `u64` commit-seq used by metadb's `seq_guard` to
/// reject stale concurrent commits; see `L2P_SEQ_OFFSET` and
/// `apply::apply_l2p_remap` for the CAS semantics. The final 8 bytes
/// are a big-endian `u64` birth_lsn — the WAL LSN at which the PBA was
/// first L2P-pointed by this volume. Stamped at apply time when
/// incoming birth_lsn is `0`; preserved otherwise (promote / scanner
/// paths that carry the source PBA's birth). Powers 's per-
/// volume dead-list emission ().
pub const LEAF_VALUE_SIZE: usize = 44;

/// Byte offset within an `L2pValue` where the 8-byte big-endian commit
/// seq lives. Onyx fills this at the adapter boundary; metadb apply
/// reads it for the seq_guard CAS check.
pub const L2P_SEQ_OFFSET: usize = 28;

/// Byte offset within an `L2pValue` where the 8-byte big-endian
/// `birth_lsn` lives. Apply stamps `lsn` here when the incoming value
/// has `birth_lsn() == 0` (fresh write); for non-zero incoming values
/// the field is preserved (promote / scanner remaps carry the source
/// PBA's original birth).
pub const L2P_BIRTH_OFFSET: usize = 36;

/// LBAs per slot of a level-1 index page, and of the smallest leaf.
pub const SLOT_LBAS: usize = leaf::MIN_LBAS;

/// `local lba >> SLOT_SHIFT` numbers the level-1 slots.
pub const SLOT_SHIFT: u32 = 7;

/// LBAs of the largest leaf; one leaf never reaches across a multiple of this.
pub const GROUP_LBAS: usize = leaf::MAX_LBAS;

/// `lba >> GROUP_SHIFT` numbers the groups, with local and global LBAs.
pub const GROUP_SHIFT: u32 = 9;

/// Level-1 slots per group.
pub const GROUP_SLOTS: usize = GROUP_LBAS / SLOT_LBAS;

/// Children per index page. Also a power of two; each level consumes
/// 8 LBA-bits.
pub const INDEX_FANOUT: usize = 256;

/// Bits of addressing consumed by one index level.
pub const INDEX_SHIFT: u32 = 8;

/// Mask selecting the slot-in-index from a `leaf_idx`-space value.
pub const INDEX_MASK: u64 = (INDEX_FANOUT as u64) - 1;

/// Bytes per child pointer (u64 page id, little-endian).
pub const INDEX_CHILD_SIZE: usize = 8;

/// Highest supported index level. Level 0 is a leaf; levels 1..=4 are
/// index pages. Level 4 covers 2 PiB of LBA space per shard — more than
/// any realistic Onyx volume fit.
pub const MAX_INDEX_LEVEL: u8 = 4;

const _: () = {
    assert!(SLOT_LBAS == 1 << SLOT_SHIFT);
    assert!(GROUP_LBAS == 1 << GROUP_SHIFT);
    assert!(INDEX_FANOUT % GROUP_SLOTS == 0);
    assert!(INDEX_FANOUT * INDEX_CHILD_SIZE <= PAGE_PAYLOAD_SIZE);
    assert!(1u64.wrapping_shl(INDEX_SHIFT) == INDEX_FANOUT as u64);
    assert!(PAGE_SIZE == PAGE_HEADER_SIZE + PAGE_PAYLOAD_SIZE);
};

/// Level byte lives at type-header offset 0.
const TYPE_HDR_LEVEL: usize = 0;
/// Leaf: log2 of the number of level-1 slots it fills.
const TYPE_HDR_SPAN: usize = 1;
/// Index: shard and number of shards, u16 BE each.
const TYPE_HDR_KEYS: usize = 2;

/// 44-byte opaque value stored against each L2P key. The engine treats
/// the first 28 bytes as opaque (Onyx encodes its `BlockmapValue`
/// there), the next 8 as `commit_seq` (seq_guard CAS), and the last 8
/// as `birth_lsn` (set by metadb's apply path on fresh writes; see
/// [`L2P_BIRTH_OFFSET`]).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct L2pValue(pub [u8; LEAF_VALUE_SIZE]);

impl L2pValue {
    /// All-zero value. Useful in tests and as a placeholder in unset
    /// leaf slots (leaves clear slots to zero on delete).
    pub const ZERO: Self = Self([0u8; LEAF_VALUE_SIZE]);

    /// Construct from a byte slice (padded with zeros if shorter than
    /// `LEAF_VALUE_SIZE`; panics if longer).
    pub fn from_slice(s: &[u8]) -> Self {
        assert!(s.len() <= LEAF_VALUE_SIZE, "value slice too long");
        let mut v = [0u8; LEAF_VALUE_SIZE];
        v[..s.len()].copy_from_slice(s);
        Self(v)
    }

    /// Onyx encoding contract: the first 8 bytes of an `L2pValue` are
    /// the big-endian `Pba` that the mapping targets. This matches the
    /// layout of `BlockmapValue` in onyx-storage; changing the L2pValue
    /// header breaks the shared apply path in
    /// [`Db::commit_ops`](crate::db::Db::commit_ops) for `WalOp::L2pRemap`.
    ///
    /// SPEC §3.1 (ONYX_INTEGRATION_SPEC.md) formalises this contract:
    /// metadb is Onyx's only client and trades the "opaque L2pValue"
    /// abstraction for a 16-byte WAL saving per remap. Anyone storing
    /// a non-Onyx payload in `L2pValue` must avoid `L2pRemap`.
    pub fn head_pba(&self) -> crate::types::Pba {
        let mut buf = [0u8; 8];
        buf.copy_from_slice(&self.0[..8]);
        u64::from_be_bytes(buf)
    }

    /// Whether `other`, at the same LBA of the same volume or of a snapshot or
    /// clone of it, is this very mapping and not a later write.
    ///
    /// The sequence number does not count: a leaf may raise an old one (see
    /// [`leaf::seq_clamps`]), and only the volume or only the snapshot rewrites
    /// it then. The birth LSN tells the writes apart.
    pub(crate) fn is_same_mapping(&self, other: &Self) -> bool {
        self.0[..L2P_SEQ_OFFSET] == other.0[..L2P_SEQ_OFFSET]
            && self.0[L2P_BIRTH_OFFSET..] == other.0[L2P_BIRTH_OFFSET..]
    }

    /// Big-endian 8-byte commit-seq stored at `[L2P_SEQ_OFFSET..]`.
    /// Onyx stamps this from the buffer pool's monotonic per-LBA seq
    /// when building the value; metadb apply uses it for the seq_guard
    /// CAS check in `apply_l2p_remap` / `apply_l2p_put`.
    ///
    /// `0` is a sentinel meaning "no seq attached" — apply skips the
    /// CAS check in either direction (incoming or stored). Used by
    /// legacy callers like `DedupScanner` and direct `insert` that
    /// don't have a buffer seq to attach.
    pub fn seq(&self) -> u64 {
        let mut buf = [0u8; 8];
        buf.copy_from_slice(&self.0[L2P_SEQ_OFFSET..L2P_SEQ_OFFSET + 8]);
        u64::from_be_bytes(buf)
    }

    /// Return a copy with the seq field replaced. Onyx's adapter uses
    /// this to stamp the buffer seq into a freshly-built value before
    /// pushing the op into a `Transaction`.
    pub fn with_seq(mut self, seq: u64) -> Self {
        self.0[L2P_SEQ_OFFSET..L2P_SEQ_OFFSET + 8].copy_from_slice(&seq.to_be_bytes());
        self
    }

    /// Big-endian 8-byte `birth_lsn` stored at `[L2P_BIRTH_OFFSET..]`.
    /// `0` is the "not yet stamped" sentinel; metadb apply replaces it
    /// with the current apply lsn before inserting. Non-zero values
    /// (carried by promote / scanner remaps) are preserved across
    /// apply so a dedup-shared PBA keeps its original first-write lsn.
    pub fn birth_lsn(&self) -> Lsn {
        let mut buf = [0u8; 8];
        buf.copy_from_slice(&self.0[L2P_BIRTH_OFFSET..L2P_BIRTH_OFFSET + 8]);
        u64::from_be_bytes(buf)
    }

    /// Return a copy with the `birth_lsn` field replaced.
    pub fn with_birth_lsn(mut self, birth_lsn: Lsn) -> Self {
        self.0[L2P_BIRTH_OFFSET..L2P_BIRTH_OFFSET + 8].copy_from_slice(&birth_lsn.to_be_bytes());
        self
    }
}

/// Initialize a fresh leaf. It holds nothing, and is no valid leaf, until
/// [`leaf_write`].
pub(crate) fn init_leaf(page: &mut Page, generation: Lsn) {
    page.bytes_mut().fill(0);
    page.write_header(&PageHeader::new(PageType::PagedLeaf, generation));
}

/// Initialize a fresh empty index page at `level` with `generation`.
/// All child slots start as `NULL_PAGE`. Caller must `seal()` before
/// persisting.
pub fn init_index(page: &mut Page, generation: Lsn, level: u8, keys: L2pKeys) {
    assert!(
        (1..=MAX_INDEX_LEVEL).contains(&level),
        "init_index: level {level} out of range 1..={MAX_INDEX_LEVEL}"
    );
    page.bytes_mut().fill(0);
    page.write_header(&PageHeader::new(PageType::PagedIndex, generation));
    let header = page.type_header_mut();
    header[TYPE_HDR_LEVEL] = level;
    header[TYPE_HDR_KEYS..TYPE_HDR_KEYS + 2].copy_from_slice(&(keys.shard() as u16).to_be_bytes());
    header[TYPE_HDR_KEYS + 2..TYPE_HDR_KEYS + 4]
        .copy_from_slice(&(keys.shards() as u16).to_be_bytes());
    // Child slots sentinel to NULL_PAGE (u64::MAX = 0xFF bytes). The
    // post-header fill covers slots 0..INDEX_FANOUT; padding past the
    // slots region stays zero.
    let slots_end = INDEX_FANOUT * INDEX_CHILD_SIZE;
    page.payload_mut()[..slots_end].fill(0xFF);
}

/// Read the level byte from a paged page. Returns 0 for leaves, 1..=4
/// for index pages. Returns `Err` if the page is not a paged type.
pub fn page_level(page: &Page) -> Result<u8> {
    match page.header()?.page_type {
        PageType::PagedLeaf => Ok(0),
        PageType::PagedIndex => Ok(page.type_header()[TYPE_HDR_LEVEL]),
        other => Err(MetaDbError::Corruption(format!(
            "paged format: expected PagedLeaf/PagedIndex, got {other:?}"
        ))),
    }
}

/// Whose keys the tree that this index page belongs to holds.
pub(crate) fn index_keys(page: &Page) -> Result<L2pKeys> {
    let at = |i: usize| {
        let b = &page.type_header()[TYPE_HDR_KEYS + i..][..2];
        u16::from_be_bytes([b[0], b[1]]) as usize
    };
    let (shard, shards) = (at(0), at(2));
    if page.header()?.page_type != PageType::PagedIndex || shard >= shards {
        return Err(MetaDbError::Corruption(format!(
            "paged index page of shard {shard} of {shards} as the root of a tree"
        )));
    }
    Ok(L2pKeys::new(shard, shards))
}

// -------- leaf accessors ---------------------------------------------------

/// Number of level-1 slots the leaf fills: 1, 2 or 4.
pub fn leaf_slots(page: &Page) -> Result<usize> {
    let shift = page.type_header()[TYPE_HDR_SPAN];
    if shift > GROUP_SLOTS.trailing_zeros() as u8 {
        return Err(MetaDbError::Corruption(format!("L2P leaf over 2^{shift} slots")));
    }
    Ok(1 << shift)
}

/// Number of LBAs the leaf covers.
pub fn leaf_lbas(page: &Page) -> Result<usize> {
    Ok(leaf_slots(page)? * SLOT_LBAS)
}

fn leaf_reader(page: &Page) -> Result<Reader<'_>> {
    Reader::new(page.payload(), leaf_lbas(page)?)
}

/// The mapping of `local_lba`, which must be one of the LBAs the leaf covers.
#[inline]
pub fn leaf_get(page: &Page, local_lba: u64) -> Result<Option<L2pValue>> {
    let lbas = leaf_lbas(page)?;
    Reader::new(page.payload(), lbas)?.get(local_lba as usize & (lbas - 1))
}

/// Visit every mapping, with the LBA counted from the start of the leaf.
pub(crate) fn leaf_for_each_at(
    page: &Page,
    mut f: impl FnMut(u64, L2pValue) -> Result<()>,
) -> Result<()> {
    leaf_reader(page)?.for_each(|lba, mapping| f(lba as u64, mapping.value()))
}

/// Visit every value of the leaf.
pub fn leaf_for_each(page: &Page, mut f: impl FnMut(L2pValue) -> Result<()>) -> Result<()> {
    leaf_for_each_at(page, |_, value| f(value))
}

/// Visit at least one value of each unit the leaf maps, for a walk that asks
/// which blocks are in use and not which LBAs map to them.
pub(crate) fn leaf_for_each_unit(
    page: &Page,
    mut f: impl FnMut(u64, L2pValue) -> Result<()>,
) -> Result<()> {
    leaf_reader(page)?.for_each_unit(|lba, mapping| f(lba as u64, mapping.value()))
}

/// Number of mapped LBAs, from the page header.
#[inline]
pub fn leaf_entry_count(page: &Page) -> u16 {
    page.key_count()
}

/// Every LBA of the leaf into `out`, which has room for exactly those.
pub(crate) fn leaf_read_into(page: &Page, out: &mut [Mapping]) -> Result<()> {
    leaf_reader(page)?.read_into(out)
}

/// Replace the contents: `payload` as [`leaf::Encoder::encode`] wrote it, for
/// `slots` slots with `mapped` mapped LBAs.
pub(crate) fn leaf_write(page: &mut Page, slots: usize, mapped: u16, payload: &[u8]) {
    page.type_header_mut()[TYPE_HDR_SPAN] = slots.trailing_zeros() as u8;
    page.set_key_count(mapped);
    page.payload_mut().copy_from_slice(payload);
}

// -------- index accessors --------------------------------------------------

/// Read child pointer at slot `i`. Returns `NULL_PAGE` for empty slots.
#[inline]
pub fn index_child_at(page: &Page, i: usize) -> PageId {
    debug_assert!(i < INDEX_FANOUT);
    let off = i * INDEX_CHILD_SIZE;
    u64::from_le_bytes(
        page.payload()[off..off + INDEX_CHILD_SIZE]
            .try_into()
            .unwrap(),
    )
}

/// Write child pointer at slot `i`. Updates the header counter if the
/// slot transitioned between null and non-null.
pub fn index_set_child(page: &mut Page, i: usize, child: PageId) {
    debug_assert!(i < INDEX_FANOUT);
    let was_null = index_child_at(page, i) == NULL_PAGE;
    let off = i * INDEX_CHILD_SIZE;
    page.payload_mut()[off..off + INDEX_CHILD_SIZE].copy_from_slice(&child.to_le_bytes());
    let becomes_null = child == NULL_PAGE;
    match (was_null, becomes_null) {
        (true, false) => {
            let n = page.key_count().wrapping_add(1);
            page.set_key_count(n);
        }
        (false, true) => {
            let n = page.key_count().saturating_sub(1);
            page.set_key_count(n);
        }
        _ => {}
    }
}

/// Number of non-null slots, read from the page header.
#[inline]
pub fn index_child_count(page: &Page) -> u16 {
    page.key_count()
}

/// The children of an index page and the slots each fills, ascending. Only a
/// leaf fills more than one.
pub(crate) fn index_children(page: &Page) -> impl Iterator<Item = (Range<usize>, PageId)> + '_ {
    let mut slot = 0;
    std::iter::from_fn(move || {
        while slot < INDEX_FANOUT && index_child_at(page, slot) == NULL_PAGE {
            slot += 1;
        }
        let first = slot;
        let child = (first < INDEX_FANOUT).then(|| index_child_at(page, first))?;
        while slot < INDEX_FANOUT && index_child_at(page, slot) == child {
            slot += 1;
        }
        Some((first..slot, child))
    })
}

/// Check that `page` is a leaf made for `slots` of its parent.
pub(crate) fn expect_leaf_at(page: &Page, pid: PageId, slots: &Range<usize>) -> Result<()> {
    let own = leaf_slots(page)?;
    if page_level(page)? != 0 || own != slots.len() || slots.start % own != 0 {
        return Err(MetaDbError::Corruption(format!(
            "L2P page {pid} linked from slots {slots:?} is of level {} and over {own} slots",
            page_level(page)?
        )));
    }
    Ok(())
}

/// LBAs per child slot of an index page at `level`.
#[inline]
pub(crate) fn slot_lbas(level: u8) -> u64 {
    debug_assert!((1..=MAX_INDEX_LEVEL).contains(&level));
    1 << (SLOT_SHIFT + INDEX_SHIFT * (level as u32 - 1))
}

/// LBAs a tree with a root at `level` can hold.
#[inline]
pub(crate) fn tree_lbas(level: u8) -> u64 {
    slot_lbas(level) << INDEX_SHIFT
}

/// The slot of `local_lba` in an index page at `level`.
#[inline]
pub(crate) fn slot_of(local_lba: u64, level: u8) -> usize {
    ((local_lba / slot_lbas(level)) & INDEX_MASK) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paged::leaf::Encoder;

    fn index(level: u8) -> Page {
        let mut p = Page::zeroed();
        init_index(&mut p, 1, level, L2pKeys::new(3, 16));
        p
    }

    /// A leaf over `slots` slots that maps every third LBA.
    fn leaf(slots: usize) -> Page {
        let mappings: Vec<Mapping> = (0..slots * SLOT_LBAS)
            .map(|i| match i % 3 {
                0 => Mapping::parse(&crate::testing::l2p_value(i as u64)).unwrap(),
                _ => Mapping::NONE,
            })
            .collect();
        let mut payload = [0; PAGE_PAYLOAD_SIZE];
        Encoder::default().encode(&mappings, &mut payload).unwrap();
        let mut p = Page::zeroed();
        init_leaf(&mut p, 1);
        let mapped = mappings.iter().filter(|m| m.mapped).count() as u16;
        leaf_write(&mut p, slots, mapped, &payload);
        p
    }

    #[test]
    fn leaves_say_what_they_cover_and_map() {
        for slots in [1, 2] {
            let mut p = leaf(slots);
            p.seal();
            p.verify(1).unwrap();
            assert_eq!(page_level(&p).unwrap(), 0);
            assert_eq!(leaf_slots(&p).unwrap(), slots);
            assert_eq!(leaf_lbas(&p).unwrap(), slots * 128);
            assert_eq!(leaf_entry_count(&p) as usize, (slots * 128).div_ceil(3));
            // Found by any local LBA of the place, wherever that is.
            let base = 5 * (slots * 128) as u64;
            for lba in 0..(slots * 128) as u64 {
                let want = (lba % 3 == 0).then(|| crate::testing::l2p_value(lba));
                assert_eq!(leaf_get(&p, base + lba).unwrap(), want);
            }
            let mut found = Vec::new();
            leaf_for_each_at(&p, |lba, value| Ok(found.push((lba, value)))).unwrap();
            assert_eq!(found.len(), leaf_entry_count(&p) as usize);
            assert!(found.iter().all(|&(lba, v)| v == crate::testing::l2p_value(lba)));
        }
        let mut p = leaf(1);
        p.type_header_mut()[TYPE_HDR_SPAN] = 3;
        assert!(leaf_get(&p, 0).is_err());
    }

    #[test]
    fn a_leaf_belongs_at_a_multiple_of_its_size() {
        let (one, two) = (leaf(1), leaf(2));
        expect_leaf_at(&one, 9, &(3..4)).unwrap();
        expect_leaf_at(&two, 9, &(2..4)).unwrap();
        assert!(expect_leaf_at(&two, 9, &(1..3)).is_err());
        assert!(expect_leaf_at(&two, 9, &(2..3)).is_err());
        assert!(expect_leaf_at(&one, 9, &(2..4)).is_err());
        assert!(expect_leaf_at(&index(1), 9, &(2..3)).is_err());
    }

    #[test]
    fn index_pages_say_their_level_and_whose_keys_they_hold() {
        for level in 1..=MAX_INDEX_LEVEL {
            let mut p = index(level);
            assert_eq!(page_level(&p).unwrap(), level);
            assert_eq!(index_keys(&p).unwrap(), L2pKeys::new(3, 16));
            p.seal();
            p.verify(1).unwrap();
        }
        assert!(index_keys(&leaf(1)).is_err());
        let mut p = index(1);
        p.type_header_mut()[TYPE_HDR_KEYS + 1] = 16;
        assert!(index_keys(&p).is_err());
    }

    #[test]
    fn index_child_slot_roundtrip() {
        let mut p = index(1);
        assert_eq!(index_child_at(&p, 0), NULL_PAGE);
        index_set_child(&mut p, 0, 100);
        index_set_child(&mut p, 255, 999);
        assert_eq!(index_child_at(&p, 0), 100);
        assert_eq!(index_child_at(&p, 255), 999);
        assert_eq!(index_child_count(&p), 2);
        index_set_child(&mut p, 0, 200);
        assert_eq!(index_child_count(&p), 2);
        index_set_child(&mut p, 0, NULL_PAGE);
        assert_eq!(index_child_count(&p), 1);
    }

    #[test]
    fn a_child_comes_once_with_all_its_slots() {
        let mut p = index(1);
        assert_eq!(index_children(&p).count(), 0);
        for (slots, pid) in [(0..4, 7), (4..5, 8), (6..8, 9), (255..256, 10)] {
            for slot in slots {
                index_set_child(&mut p, slot, pid);
            }
        }
        let children: Vec<_> = index_children(&p).collect();
        assert_eq!(children, [(0..4, 7), (4..5, 8), (6..8, 9), (255..256, 10)]);
    }

    #[test]
    fn an_lba_is_the_path_to_its_leaf() {
        assert_eq!(tree_lbas(1), 256 * 128);
        assert_eq!(tree_lbas(4), 1 << 39);
        let lba = (0x12_34_56_78 << SLOT_SHIFT) | 0x7F;
        let path: Vec<usize> = (1..=4).map(|level| slot_of(lba, level)).collect();
        assert_eq!(path, [0x78, 0x56, 0x34, 0x12]);
    }
}
