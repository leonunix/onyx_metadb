//! The pages below the high-water mark that are free.

use crate::types::{FIRST_DATA_PAGE, PageId};

pub(super) struct FreePages {
    /// One bit per page from [`FIRST_DATA_PAGE`] to the high-water mark, set
    /// iff the page is free. This is what a manifest persists.
    bitmap: Vec<u8>,
    /// Set bits in `bitmap`.
    len: usize,
    /// Every free page, the last freed on top. It also holds pages a run took
    /// or the tail lost since they were pushed; their bit is clear, and
    /// whoever meets them drops them. Searching the stack for them would cost
    /// its whole length, hundreds of millions of pages on a large device.
    stack: Vec<PageId>,
    /// Bitmap word where the next search for a run starts.
    cursor: usize,
}

impl FreePages {
    pub(super) fn new(high_water: u64, mut free: Vec<PageId>) -> Self {
        let mut pages = Self {
            bitmap: vec![0; bitmap_len(high_water)],
            len: 0,
            stack: Vec::new(),
            cursor: 0,
        };
        free.retain(|&pid| (FIRST_DATA_PAGE..high_water).contains(&pid) && pages.mark(pid, true));
        pages.stack = free;
        pages
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn bitmap(&self) -> &[u8] {
        &self.bitmap
    }

    pub(super) fn contains(&self, pid: PageId) -> bool {
        let (byte, bit) = position(pid);
        self.bitmap.get(byte).is_some_and(|b| b & bit != 0)
    }

    /// Follow a high-water mark that moved up.
    pub(super) fn grow(&mut self, high_water: u64) {
        self.bitmap.resize(bitmap_len(high_water), 0);
    }

    /// `pid` must not be free yet.
    pub(super) fn push(&mut self, pid: PageId) {
        let changed = self.mark(pid, true);
        debug_assert!(changed, "page {pid} freed twice");
        self.stack.push(pid);
        if self.stack.len() > 2 * self.len + 4096 {
            self.drop_stale();
        }
    }

    pub(super) fn pop(&mut self) -> Option<PageId> {
        while let Some(pid) = self.stack.pop() {
            if self.contains(pid) {
                self.mark(pid, false);
                return Some(pid);
            }
        }
        None
    }

    /// Take `count` adjacent pages.
    pub(super) fn take_run(&mut self, count: usize) -> Option<PageId> {
        if count == 0 || count > self.len {
            return None;
        }
        let from = std::mem::take(&mut self.cursor);
        let mut found = self.find_run(from, count);
        if found.is_none() && from > 0 {
            found = self.find_run(0, count);
        }
        let start = found?;
        self.cursor = (start + count) / 64;
        let start = FIRST_DATA_PAGE + start as u64;
        for pid in start..start + count as u64 {
            self.mark(pid, false);
        }
        Some(start)
    }

    /// Give up the free pages right below `high_water`; returns where it is
    /// now.
    pub(super) fn cut_tail(&mut self, mut high_water: u64) -> u64 {
        while high_water > FIRST_DATA_PAGE && self.contains(high_water - 1) {
            high_water -= 1;
            self.mark(high_water, false);
        }
        self.bitmap.truncate(bitmap_len(high_water));
        self.cursor = self.cursor.min(self.bitmap.len() / 8);
        high_water
    }

    /// Returns whether that changed anything.
    fn mark(&mut self, pid: PageId, free: bool) -> bool {
        let (byte, bit) = position(pid);
        let changed = (self.bitmap[byte] & bit != 0) != free;
        if changed {
            self.bitmap[byte] ^= bit;
            if free {
                self.len += 1;
            } else {
                self.len -= 1;
            }
        }
        changed
    }

    fn drop_stale(&mut self) {
        let mut stack = std::mem::take(&mut self.stack);
        // Clearing the bit of every page kept drops its duplicates as well.
        stack.retain(|&pid| self.contains(pid) && self.mark(pid, false));
        for &pid in &stack {
            self.mark(pid, true);
        }
        self.stack = stack;
    }

    /// Bit where `count` set bits in a row start, searching from word `from`.
    fn find_run(&self, from: usize, count: usize) -> Option<usize> {
        // Set bits right below the current word.
        let mut below = 0;
        for (i, bytes) in self.bitmap[from * 8..].chunks(8).enumerate() {
            let mut word = [0; 8];
            word[..bytes.len()].copy_from_slice(bytes);
            let word = u64::from_le_bytes(word);
            let base = (from + i) * 64;
            if below + word.trailing_ones() as usize >= count {
                return Some(base - below);
            }
            if word == u64::MAX {
                below += 64;
                continue;
            }
            if let Some(bit) = run_in_word(word, count) {
                return Some(base + bit);
            }
            below = word.leading_ones() as usize;
        }
        None
    }
}

fn bitmap_len(high_water: u64) -> usize {
    (high_water.saturating_sub(FIRST_DATA_PAGE) as usize).div_ceil(8)
}

fn position(pid: PageId) -> (usize, u8) {
    let bit = (pid - FIRST_DATA_PAGE) as usize;
    (bit / 8, 1 << (bit % 8))
}

fn run_in_word(mut word: u64, count: usize) -> Option<usize> {
    if count >= 64 {
        return None;
    }
    // Bit i of `word` stays set while bits i..i + have all are.
    let mut have = 1;
    while have < count && word != 0 {
        let step = have.min(count - have);
        word &= word >> step;
        have += step;
    }
    (word != 0).then(|| word.trailing_zeros() as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    use rand::{Rng, SeedableRng};
    use rand_chacha::ChaCha8Rng;

    fn has_run(free: &BTreeSet<PageId>, count: usize) -> bool {
        let mut run = 0;
        let mut last = 0;
        free.iter().any(|&pid| {
            run = if pid == last + 1 { run + 1 } else { 1 };
            last = pid;
            run >= count
        })
    }

    #[test]
    fn random_operations_match_a_plain_set() {
        for seed in 0..20 {
            let mut rng = ChaCha8Rng::seed_from_u64(seed);
            let mut high_water = FIRST_DATA_PAGE;
            let mut pages = FreePages::new(high_water, Vec::new());
            let mut free = BTreeSet::new();
            let mut most = 0;
            for step in 0..4000 {
                let ctx = format!("seed {seed} step {step}");
                match rng.r#gen::<u32>() % 10 {
                    0 => {
                        high_water += rng.r#gen::<u64>() % 300;
                        pages.grow(high_water);
                    }
                    1..=4 if high_water > FIRST_DATA_PAGE => {
                        let span = high_water - FIRST_DATA_PAGE;
                        let start = FIRST_DATA_PAGE + rng.r#gen::<u64>() % span;
                        let count = 1 + rng.r#gen::<u64>() % 200;
                        for pid in start..(start + count).min(high_water) {
                            if free.insert(pid) {
                                pages.push(pid);
                            }
                        }
                    }
                    5 | 6 => {
                        for _ in 0..rng.r#gen::<u32>() % 100 {
                            match pages.pop() {
                                Some(pid) => assert!(free.remove(&pid), "{ctx}: {pid}"),
                                None => assert!(free.is_empty(), "{ctx}"),
                            }
                        }
                    }
                    7 | 8 => {
                        let count = 1 + rng.r#gen::<usize>() % 260;
                        match pages.take_run(count) {
                            Some(start) => {
                                for pid in start..start + count as u64 {
                                    assert!(free.remove(&pid), "{ctx}: {pid}");
                                }
                            }
                            None => assert!(!has_run(&free, count), "{ctx}: {count}"),
                        }
                    }
                    _ => {
                        high_water = pages.cut_tail(high_water);
                        while let Some(&pid) = free.last()
                            && pid >= high_water
                        {
                            free.remove(&pid);
                        }
                        assert!(!free.contains(&(high_water - 1)), "{ctx}");
                    }
                }
                assert_eq!(pages.len(), free.len(), "{ctx}");
                most = most.max(free.len());
                assert!(pages.stack.len() <= 2 * most + 4097, "{ctx}");
            }
            let bits: BTreeSet<_> = (FIRST_DATA_PAGE..high_water)
                .filter(|&pid| pages.contains(pid))
                .collect();
            assert_eq!(bits, free, "seed {seed}");
        }
    }
}
