//! Which keys a shard holds, and the dense numbering it keeps them under.
//!
//! A table over dense keys (LBAs, PBAs) is split over `n` shards, and each shard
//! indexes its part with an array-like structure: a radix tree, a flat page
//! table. If the shard used the global key as its index, only one in `n` places
//! would ever be filled, and the index would be `n` times larger than needed.
//! So the keys are dealt out in groups of `1 << SHIFT` consecutive ones: of any
//! `n` groups in a row (`n * k .. n * (k + 1)`) each shard gets exactly one, and
//! files it as its group number `k`. Which shard gets which one is turned by a
//! hash of `k`, so that a stride in the keys does not end up on one shard.
//!
//! Within a shard, local keys ascend with the global ones.
//!
//! This is part of the on-disk format.

use std::ops::{Bound, Range, RangeBounds};

use xxhash_rust::xxh3::xxh3_64;

/// One shard's share of the keys. See the module documentation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardKeys<const SHIFT: u32> {
    shard: u32,
    shards: u32,
}

impl<const SHIFT: u32> ShardKeys<SHIFT> {
    /// Keys per group.
    pub const GROUP: u64 = 1 << SHIFT;
    /// The only shard there is: local and global keys are the same.
    pub const WHOLE: Self = Self { shard: 0, shards: 1 };

    pub fn new(shard: usize, shards: usize) -> Self {
        assert!(shard < shards && shards <= u16::MAX as usize, "shard {shard} of {shards}");
        Self {
            shard: shard as u32,
            shards: shards as u32,
        }
    }

    pub fn shard(&self) -> usize {
        self.shard as usize
    }

    pub fn shards(&self) -> usize {
        self.shards as usize
    }

    /// The shard, out of `shards`, that `key` belongs to.
    #[inline]
    pub fn route(key: u64, shards: usize) -> usize {
        if shards <= 1 {
            return 0;
        }
        let n = shards as u64;
        let group = key >> SHIFT;
        ((group % n + turn(group / n, n)) % n) as usize
    }

    /// `key` in this shard's numbering, `None` if it belongs to another shard.
    #[inline]
    pub fn local(&self, key: u64) -> Option<u64> {
        if self.shards == 1 {
            return Some(key);
        }
        (Self::route(key, self.shards()) == self.shard())
            .then(|| ((key >> SHIFT) / u64::from(self.shards)) << SHIFT | key & (Self::GROUP - 1))
    }

    /// The key that this shard keeps under `local`.
    #[inline]
    pub fn global(&self, local: u64) -> u64 {
        if self.shards == 1 {
            return local;
        }
        let round = local >> SHIFT;
        (round * u64::from(self.shards) + self.place(round)) << SHIFT | local & (Self::GROUP - 1)
    }

    /// The first local key whose global one is `key` or higher.
    pub fn local_from(&self, key: u64) -> u64 {
        if self.shards == 1 {
            return key;
        }
        let n = u64::from(self.shards);
        let group = key >> SHIFT;
        let round = group / n;
        match self.place(round).cmp(&(group % n)) {
            std::cmp::Ordering::Equal => round << SHIFT | key & (Self::GROUP - 1),
            std::cmp::Ordering::Greater => round << SHIFT,
            std::cmp::Ordering::Less => (round + 1) << SHIFT,
        }
    }

    /// The local keys whose global ones are in `range`. `u64::MAX` is no key.
    pub fn local_range(&self, range: &(impl RangeBounds<u64> + ?Sized)) -> Range<u64> {
        let start = match range.start_bound() {
            Bound::Included(&key) => key,
            Bound::Excluded(&key) => key.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&key) => key.saturating_add(1),
            Bound::Excluded(&key) => key,
            Bound::Unbounded => u64::MAX,
        };
        let end = if end == u64::MAX { end } else { self.local_from(end) };
        self.local_from(start)..end
    }

    /// Which group of round `round` this shard has.
    fn place(&self, round: u64) -> u64 {
        let n = u64::from(self.shards);
        (u64::from(self.shard) + n - turn(round, n)) % n
    }
}

#[inline]
fn turn(round: u64, shards: u64) -> u64 {
    xxh3_64(&round.to_be_bytes()) % shards
}

#[cfg(test)]
mod tests {
    use super::*;

    type Keys = ShardKeys<9>;

    #[test]
    fn every_key_has_one_place_and_the_places_have_no_holes() {
        for n in [1usize, 2, 3, 16, 31] {
            let mut filled = vec![0u64; n];
            for group in 0..(n as u64 * 50) {
                let key = group * Keys::GROUP + group % Keys::GROUP;
                let owner = Keys::route(key, n);
                for shard in 0..n {
                    let keys = Keys::new(shard, n);
                    let local = keys.local(key);
                    assert_eq!(local.is_some(), shard == owner);
                    if let Some(local) = local {
                        assert_eq!(keys.global(local), key);
                        // Groups arrive in ascending order without a gap.
                        assert_eq!(local >> 9, filled[shard]);
                        filled[shard] += 1;
                    }
                }
            }
            assert!(filled.iter().all(|&groups| groups == 50), "{n} shards: {filled:?}");
        }
    }

    #[test]
    fn a_range_is_the_same_keys_in_both_numberings() {
        let n = 5;
        let end = Keys::GROUP * 40;
        for shard in 0..n {
            let keys = Keys::new(shard, n);
            for (from, to) in [(0, 1), (3, 700), (511, 513), (1000, 9000), (5120, 5120), (77, end)] {
                let want: Vec<u64> = (from..to).filter(|&k| Keys::route(k, n) == shard).collect();
                let got = |r: Range<u64>| r.map(|local| keys.global(local)).collect::<Vec<_>>();
                assert_eq!(got(keys.local_range(&(from..to))), want, "{from}..{to}");
                if from < to {
                    assert_eq!(got(keys.local_range(&(from..=to - 1))), want);
                }
            }
            assert_eq!(keys.local_range(&..), keys.local_from(0)..u64::MAX);
            assert_eq!(keys.local_range(&(0..=u64::MAX)).end, u64::MAX);
        }
    }

    #[test]
    fn strides_do_not_pile_up_on_one_shard() {
        let n = 16;
        for stride_groups in [16u64, 32, 128, 1 << 20] {
            let mut hits = vec![0u32; n];
            for i in 0..1600 {
                hits[Keys::route(i * stride_groups * Keys::GROUP, n)] += 1;
            }
            assert!(hits.iter().all(|&h| (50..200).contains(&h)), "{stride_groups}: {hits:?}");
        }
    }
}
