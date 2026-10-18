//! BFG-slotted pending dedup-index mutations — the in-RAM half of the
//! dedup_index's checkpoint atomicity.
//!
//! # Responsibility
//!
//! Apply never touches cuckoo pages. Every `DedupPut` / `DedupDelete` (and
//! the compare variants) merges into the staging slot of its commit's BFG
//! (`bfg & (BFG_SIZE - 1)`, the same ring the refcount deltas use), and the
//! sync cycle for BFG `b` drains exactly slot `b` into the on-disk table
//! (COW, published with the manifest that also publishes BFG `b`'s L2P and
//! refcount state). A crash therefore loses a BFG's dedup mutations together
//! with its refcount deltas and L2P remaps — onyx's LV2 replay re-derives
//! all three — instead of leaving the table ahead of the ledger.
//!
//! Reads see staging first: [`DedupStaging::lookup`] returns the newest
//! mutation across every slot, so the logical index is always "durable table
//! + staged mutations in LSN order".
//!
//! ## Merge rule = last-LSN-wins (NOT additive)
//!
//! Within a slot the latest mutation for a hash supersedes earlier ones. Two
//! concurrent applies on the same hash finish in arbitrary wall-clock order,
//! so the merge compares LSNs and keeps the higher. Across slots no merge
//! happens: the BFG invariant `max(LSN in BFG_n) <= min(LSN in BFG_n+1)`
//! makes a newer slot's entry always newer, and draining slots in BFG order
//! reproduces the apply order.
//!
//! # Concurrency
//!
//! One mutex per staging shard (routed by the hash fingerprint) covers all
//! eight slot maps, so a lookup takes one lock. The drain reads a slot with
//! [`DedupStaging::collect`] and, once its pages are installed, removes
//! exactly the entries it drained ([`DedupStaging::clear_exact`]) — entries
//! merged into the slot meanwhile (only possible for the all-slots drain of
//! the threads-off flush) survive for the next checkpoint.

use std::collections::HashMap;

use parking_lot::Mutex;

use crate::bfg::BFG_SIZE;
use crate::dedup_types::{DedupValue, Hash8};
use crate::types::{Bfg, Lsn};

/// One pending dedup-index mutation for a hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StagedMutation {
    Put { value: DedupValue, lsn: Lsn },
    Delete { lsn: Lsn },
}

impl StagedMutation {
    #[inline]
    pub(crate) fn lsn(&self) -> Lsn {
        match self {
            StagedMutation::Put { lsn, .. } => *lsn,
            StagedMutation::Delete { lsn } => *lsn,
        }
    }
}

/// Result of consulting the staging layer for a hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StagedLookup {
    /// A staged `Put` is the latest mutation — the dedup_index value is
    /// `value`, shadowing whatever the on-disk cuckoo holds.
    Present(DedupValue),
    /// A staged `Delete` is the latest mutation — the hash is logically
    /// absent regardless of the on-disk cuckoo.
    Tombstone,
    /// Nothing staged for this hash — fall through to L1 / cuckoo.
    Absent,
}

/// Slot index of `bfg` in the BFG ring.
#[inline]
pub(crate) fn slot_of(bfg: Bfg) -> usize {
    (bfg & (BFG_SIZE as u64 - 1)) as usize
}

struct Slots {
    maps: [HashMap<Hash8, StagedMutation>; BFG_SIZE],
    len: usize,
}

impl Slots {
    fn new() -> Self {
        Self {
            maps: std::array::from_fn(|_| HashMap::new()),
            len: 0,
        }
    }
}

#[inline]
fn merge_into(map: &mut HashMap<Hash8, StagedMutation>, hash: Hash8, m: StagedMutation) -> bool {
    use std::collections::hash_map::Entry;
    match map.entry(hash) {
        Entry::Occupied(mut e) => {
            // `>=` (not `>`) so an equal-LSN follow-up in the same batch
            // keeps the later op.
            if m.lsn() >= e.get().lsn() {
                *e.get_mut() = m;
            }
            false
        }
        Entry::Vacant(e) => {
            e.insert(m);
            true
        }
    }
}

/// All staging shards. Routed by the low-32-bit fingerprint so a hash
/// always lands on the same shard.
pub(crate) struct DedupStaging {
    shards: Box<[Mutex<Slots>]>,
}

impl DedupStaging {
    /// `shard_count` is `cfg.dedup_shards` (validated power-of-two, ≥ 1).
    pub(crate) fn new(shard_count: usize) -> Self {
        let shard_count = shard_count.max(1);
        let shards = (0..shard_count)
            .map(|_| Mutex::new(Slots::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self { shards }
    }

    #[inline]
    fn shard_idx(&self, hash: &Hash8) -> usize {
        let n = self.shards.len();
        let fp = super::fp_of(hash) as usize;
        if n.is_power_of_two() {
            fp & (n - 1)
        } else {
            fp % n
        }
    }

    pub(crate) fn merge_put(&self, bfg: Bfg, hash: Hash8, value: DedupValue, lsn: Lsn) {
        self.merge(bfg, hash, StagedMutation::Put { value, lsn });
    }

    pub(crate) fn merge_delete(&self, bfg: Bfg, hash: Hash8, lsn: Lsn) {
        self.merge(bfg, hash, StagedMutation::Delete { lsn });
    }

    fn merge(&self, bfg: Bfg, hash: Hash8, m: StagedMutation) {
        let mut slots = self.shards[self.shard_idx(&hash)].lock();
        if merge_into(&mut slots.maps[slot_of(bfg)], hash, m) {
            slots.len += 1;
        }
    }

    /// The newest staged mutation for `hash` across every slot.
    pub(crate) fn lookup(&self, hash: &Hash8) -> StagedLookup {
        let slots = self.shards[self.shard_idx(hash)].lock();
        if slots.len == 0 {
            return StagedLookup::Absent;
        }
        let mut best: Option<StagedMutation> = None;
        for map in slots.maps.iter() {
            if let Some(m) = map.get(hash)
                && best.is_none_or(|b| m.lsn() >= b.lsn())
            {
                best = Some(*m);
            }
        }
        match best {
            Some(StagedMutation::Put { value, .. }) => StagedLookup::Present(value),
            Some(StagedMutation::Delete { .. }) => StagedLookup::Tombstone,
            None => StagedLookup::Absent,
        }
    }

    /// Every mutation staged in `slots`, merged per hash (last-LSN-wins) when
    /// more than one slot is drained. Order is unspecified.
    pub(crate) fn collect(&self, slots: &[usize]) -> Vec<(Hash8, StagedMutation)> {
        let mut out: HashMap<Hash8, StagedMutation> = HashMap::new();
        for shard in self.shards.iter() {
            let guard = shard.lock();
            if guard.len == 0 {
                continue;
            }
            for &slot in slots {
                for (hash, m) in guard.maps[slot].iter() {
                    merge_into(&mut out, *hash, *m);
                }
            }
        }
        out.into_iter().collect()
    }

    /// Remove the entries a drain consumed: for each drained `(hash, m)`,
    /// delete the hash from every slot in `slots` whose entry is not newer
    /// than `m`. A mutation merged after `collect` carries a higher LSN and
    /// survives.
    pub(crate) fn clear_exact(&self, slots: &[usize], drained: &[(Hash8, StagedMutation)]) {
        for (hash, m) in drained {
            let mut guard = self.shards[self.shard_idx(hash)].lock();
            let mut removed = 0;
            for &slot in slots {
                let map = &mut guard.maps[slot];
                if map.get(hash).is_some_and(|cur| cur.lsn() <= m.lsn()) {
                    map.remove(hash);
                    removed += 1;
                }
            }
            guard.len -= removed;
        }
    }

    /// Entries staged in one slot across all shards.
    #[cfg(test)]
    pub(crate) fn slot_len(&self, slot: usize) -> usize {
        self.shards.iter().map(|s| s.lock().maps[slot].len()).sum()
    }

    /// Entries staged across all slots and shards.
    pub(crate) fn total_len(&self) -> usize {
        self.shards.iter().map(|s| s.lock().len).sum()
    }

    /// Newest staged mutation per hash across all slots, for callers that
    /// need the complete logical index (e.g. [`super::DedupIndex::iter`]).
    /// Cold path.
    pub(crate) fn snapshot_all(&self) -> HashMap<Hash8, StagedMutation> {
        let all: Vec<usize> = (0..BFG_SIZE).collect();
        self.collect(&all).into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h(b: u8) -> Hash8 {
        [b; 8]
    }
    fn dv(b: u8) -> DedupValue {
        let mut x = [0u8; 28];
        x[0] = b;
        DedupValue(x)
    }

    #[test]
    fn put_then_lookup() {
        let s = DedupStaging::new(4);
        s.merge_put(1, h(1), dv(7), 100);
        assert_eq!(s.lookup(&h(1)), StagedLookup::Present(dv(7)));
        assert_eq!(s.lookup(&h(2)), StagedLookup::Absent);
    }

    #[test]
    fn delete_tombstones() {
        let s = DedupStaging::new(4);
        s.merge_put(1, h(1), dv(7), 100);
        s.merge_delete(1, h(1), 101);
        assert_eq!(s.lookup(&h(1)), StagedLookup::Tombstone);
    }

    #[test]
    fn last_lsn_wins_regardless_of_call_order() {
        let s = DedupStaging::new(4);
        s.merge_put(1, h(1), dv(9), 200);
        s.merge_put(1, h(1), dv(7), 100);
        assert_eq!(s.lookup(&h(1)), StagedLookup::Present(dv(9)));
        s.merge_delete(1, h(1), 200);
        assert_eq!(s.lookup(&h(1)), StagedLookup::Tombstone);
    }

    #[test]
    fn newer_slot_shadows_older_slot() {
        let s = DedupStaging::new(1);
        s.merge_put(5, h(1), dv(1), 100);
        s.merge_delete(6, h(1), 150);
        assert_eq!(s.lookup(&h(1)), StagedLookup::Tombstone);
        // Draining slot 5 leaves slot 6's delete visible.
        let drained = s.collect(&[slot_of(5)]);
        assert_eq!(drained.len(), 1);
        s.clear_exact(&[slot_of(5)], &drained);
        assert_eq!(s.lookup(&h(1)), StagedLookup::Tombstone);
        assert_eq!(s.total_len(), 1);
        let drained = s.collect(&[slot_of(6)]);
        s.clear_exact(&[slot_of(6)], &drained);
        assert_eq!(s.lookup(&h(1)), StagedLookup::Absent);
        assert_eq!(s.total_len(), 0);
    }

    #[test]
    fn clear_exact_keeps_a_newer_merge_into_the_same_slot() {
        let s = DedupStaging::new(2);
        s.merge_put(3, h(1), dv(1), 100);
        let drained = s.collect(&[slot_of(3)]);
        s.merge_put(3, h(1), dv(2), 101);
        s.clear_exact(&[slot_of(3)], &drained);
        assert_eq!(s.lookup(&h(1)), StagedLookup::Present(dv(2)));
        assert_eq!(s.slot_len(slot_of(3)), 1);
    }

    #[test]
    fn multi_slot_collect_merges_per_hash() {
        let s = DedupStaging::new(2);
        s.merge_put(1, h(1), dv(1), 100);
        s.merge_put(2, h(1), dv(2), 200);
        s.merge_put(2, h(2), dv(3), 201);
        let all: Vec<usize> = (0..BFG_SIZE).collect();
        let mut drained = s.collect(&all);
        drained.sort_by_key(|(hash, _)| *hash);
        assert_eq!(
            drained,
            vec![
                (h(1), StagedMutation::Put { value: dv(2), lsn: 200 }),
                (h(2), StagedMutation::Put { value: dv(3), lsn: 201 }),
            ]
        );
        s.clear_exact(&all, &drained);
        assert_eq!(s.total_len(), 0);
    }
}
