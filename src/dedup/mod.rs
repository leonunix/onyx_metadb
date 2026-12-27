//! Onyx-aware dedup index built around a four-tier cache:
//!
//! ```text
//! ┌───────────────────────────────────────────────────────┐
//! │ L0  in-memory filter over all hashes                  │
//! │     not in L0  →  guaranteed MISS  (short-circuit)    │
//! │     in L0      →  consult lower tiers                 │
//! ├───────────────────────────────────────────────────────┤
//! │ L1  in-memory hot cache, fp → (full hash, DedupValue) │
//! │     LRU bounded by `dedup_l1_cache_entries`           │
//! ├───────────────────────────────────────────────────────┤
//! │ L2  shared `PageCache` (already exists; cuckoo pages  │
//! │     read here on first touch, stay hot under LRU)     │
//! ├───────────────────────────────────────────────────────┤
//! │ L3  on-disk cuckoo hash table                         │
//! └───────────────────────────────────────────────────────┘
//! ```
//!
//! L2 reuses [`crate::cache::PageCache`] without changes. Mutations are
//! staged per BFG and drained into L3 by the checkpoint (see [`index`]).

pub mod cuckoo;
pub mod index;
pub mod l1_cache;
pub mod sketch;
pub(crate) mod staging;

pub use cuckoo::CuckooHash;
pub use index::{DedupIndex, DedupMigrationStatus, MAX_FILL_PCT, MigrateStepStats, TierSizes};
pub use l1_cache::L1HotCache;
pub use sketch::FpSketch;

use crate::dedup_types::Hash8;

/// The first four bytes of a `Hash8`, the key of L1. Hashes are uniformly
/// distributed, so any 32 bits do for a cache that compares the whole hash.
#[inline]
pub fn fp_of(hash: &Hash8) -> u32 {
    u32::from_le_bytes([hash[0], hash[1], hash[2], hash[3]])
}

/// What L0 takes for `hash`: all of it, see [`sketch`].
#[inline]
pub(crate) fn filter_item(hash: &Hash8) -> u64 {
    u64::from_le_bytes(*hash)
}

#[cfg(test)]
mod fp_tests {
    use super::*;

    #[test]
    fn fp_distinguishes_distinct_hashes() {
        let mut a = [0u8; 8];
        a[..4].copy_from_slice(&0xDEAD_BEEFu32.to_le_bytes());
        let mut b = [0u8; 8];
        b[..4].copy_from_slice(&0x1234_5678u32.to_le_bytes());
        assert_eq!(fp_of(&a), 0xDEAD_BEEF);
        assert_eq!(fp_of(&b), 0x1234_5678);
        assert_ne!(fp_of(&a), fp_of(&b));
    }

    #[test]
    fn fp_collides_when_first_bytes_match() {
        // Distinct hashes whose first 4 bytes are identical share an
        // fp. L1 must tolerate this.
        let mut a = [0u8; 8];
        let mut b = [0u8; 8];
        a[..4].copy_from_slice(&[1, 2, 3, 4]);
        b[..4].copy_from_slice(&[1, 2, 3, 4]);
        a[7] = 0xAA;
        b[7] = 0xBB;
        assert_eq!(fp_of(&a), fp_of(&b));
        assert_ne!(a, b);
    }
}
