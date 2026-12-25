//! The pages below the high-water mark that are free.

use crate::types::{FIRST_DATA_PAGE, PageId};

/// Pages that one word of the bitmap covers: 256 KiB of the device.
const WORD_PAGES: usize = 64;
/// Words that are counted together: 256 MiB of the device.
const GROUP_WORDS: usize = 1024;

/// How many words have n free pages.
type Words = [u32; WORD_PAGES + 1];

/// Pages are handed out in the order of their ids, all free ones of a word
/// before the next word, and words with many of them are preferred. A
/// checkpoint sorts what it writes, so its pages leave as large requests;
/// scattered ones cost the disks a request per page, 200k a second on the box.
///
/// The next word is far away from the last one: a mirrored device keeps
/// neighbouring ones on the same two disks, and those had to take a whole
/// checkpoint while the others had nothing to do.
pub(super) struct FreePages {
    /// One bit per page from [`FIRST_DATA_PAGE`] to the high-water mark, set
    /// iff the page is free. This is what a manifest persists.
    bitmap: Vec<u8>,
    /// Set bits in `bitmap`.
    len: usize,
    words: Words,
    /// The same for each [`GROUP_WORDS`] words. Those with many free pages lie
    /// together, so that a search word by word may pass millions of others.
    groups: Vec<Words>,
    /// Word that pages are taken from until it has none left.
    open: usize,
    /// Where the last search for one started.
    at: usize,
    /// Bitmap word where the next search for a run starts.
    cursor: usize,
}

impl FreePages {
    pub(super) fn new(high_water: u64, free: Vec<PageId>) -> Self {
        let mut bitmap = vec![0; bitmap_len(high_water)];
        for pid in free {
            if (FIRST_DATA_PAGE..high_water).contains(&pid) {
                let (byte, bit) = position(pid);
                bitmap[byte] |= bit;
            }
        }
        let mut pages = Self {
            bitmap,
            len: 0,
            words: [0; WORD_PAGES + 1],
            groups: Vec::new(),
            open: 0,
            at: 0,
            cursor: 0,
        };
        pages.count_words(0);
        for word in 0..pages.word_count() {
            pages.len += pages.word(word).count_ones() as usize;
        }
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
        let before = self.word_count();
        self.bitmap.resize(bitmap_len(high_water), 0);
        self.count_words(before);
    }

    /// `pid` must not be free yet.
    pub(super) fn push(&mut self, pid: PageId) {
        let changed = self.mark(pid, true);
        debug_assert!(changed, "page {pid} freed twice");
    }

    /// Whether whole words are free, more than a few.
    pub(super) fn has_whole_words(&self) -> bool {
        self.words[WORD_PAGES] as usize > self.few()
    }

    /// Append `count` free pages to `out`, all there are if they are fewer.
    pub(super) fn take(&mut self, count: usize, out: &mut Vec<PageId>) {
        for _ in 0..count.min(self.len) {
            let mut word = self.word(self.open);
            if word == 0 {
                self.open = self.next_word();
                word = self.word(self.open);
            }
            let bit = self.open * WORD_PAGES + word.trailing_zeros() as usize;
            let pid = FIRST_DATA_PAGE + bit as u64;
            self.mark(pid, false);
            out.push(pid);
        }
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
        // The words that go have no free page left.
        for word in bitmap_len(high_water).div_ceil(8)..self.word_count() {
            self.words[0] -= 1;
            self.groups[word / GROUP_WORDS][0] -= 1;
        }
        self.bitmap.truncate(bitmap_len(high_water));
        self.groups.truncate(self.word_count().div_ceil(GROUP_WORDS));
        self.cursor = self.cursor.min(self.bitmap.len() / 8);
        high_water
    }

    /// Returns whether that changed anything.
    fn mark(&mut self, pid: PageId, free: bool) -> bool {
        let (byte, bit) = position(pid);
        let changed = (self.bitmap[byte] & bit != 0) != free;
        if changed {
            let before = self.word(byte / 8).count_ones() as usize;
            let after = if free { before + 1 } else { before - 1 };
            self.bitmap[byte] ^= bit;
            for words in [&mut self.words, &mut self.groups[byte / 8 / GROUP_WORDS]] {
                words[before] -= 1;
                words[after] += 1;
            }
            self.len = self.len + after - before;
        }
        changed
    }

    /// Count the words from `first` on, which are new.
    fn count_words(&mut self, first: usize) {
        self.groups
            .resize(self.word_count().div_ceil(GROUP_WORDS), [0; WORD_PAGES + 1]);
        for word in first..self.word_count() {
            let free = self.word(word).count_ones() as usize;
            self.words[free] += 1;
            self.groups[word / GROUP_WORDS][free] += 1;
        }
    }

    fn word_count(&self) -> usize {
        self.bitmap.len().div_ceil(8)
    }

    fn word(&self, index: usize) -> u64 {
        let bytes = self.bitmap.get(index * 8..).unwrap_or_default();
        let mut word = [0; 8];
        let len = bytes.len().min(8);
        word[..len].copy_from_slice(&bytes[..len]);
        u64::from_le_bytes(word)
    }

    /// So few words are not worth keeping a whole checkpoint to them.
    fn few(&self) -> usize {
        self.word_count() / 1024
    }

    /// The next word to take pages from, among those with the most free pages.
    /// Steps of a golden section of the device spread any number of words in a
    /// row evenly, also if only some groups have such words. There must be a
    /// free page.
    fn next_word(&mut self) -> usize {
        let mut found = 0;
        let most = (1..=WORD_PAGES).rev().find(|&free| {
            found += self.words[free] as usize;
            found > self.few()
        });
        let most = most.unwrap_or(1);
        let count = self.word_count();
        let step = (count as f64 * 0.618_034) as usize + 1;
        let groups = &self.groups;
        let good = |group: &usize| groups[*group][most..].iter().any(|&words| words > 0);
        let group = (0..64)
            .map(|_| {
                self.at = (self.at + step) % count;
                self.at / GROUP_WORDS
            })
            .find(good)
            .or_else(|| (0..groups.len()).find(good))
            .expect("a free page");
        (group * GROUP_WORDS..count)
            .find(|&word| self.word(word).count_ones() as usize >= most)
            .expect("counted in its group")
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
                        let count = rng.r#gen::<usize>() % 100;
                        let mut taken = Vec::new();
                        pages.take(count, &mut taken);
                        assert_eq!(taken.len(), count.min(free.len()), "{ctx}");
                        for pid in taken {
                            assert!(free.remove(&pid), "{ctx}: {pid}");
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
            }
            let bits: BTreeSet<_> = (FIRST_DATA_PAGE..high_water)
                .filter(|&pid| pages.contains(pid))
                .collect();
            assert_eq!(bits, free, "seed {seed}");
            let fresh = FreePages::new(high_water, free.into_iter().collect());
            assert_eq!(pages.words, fresh.words, "seed {seed}");
            assert_eq!(pages.groups, fresh.groups, "seed {seed}");
        }
    }
    /// Lengths of the runs in `pids`.
    fn runs(pids: &[PageId]) -> Vec<usize> {
        let ends = pids.windows(2).filter(|pair| pair[1] != pair[0] + 1);
        let mut runs = vec![1; ends.count() + 1];
        let mut run = 0;
        for pair in pids.windows(2) {
            run += usize::from(pair[1] != pair[0] + 1);
            runs[run] += usize::from(pair[1] == pair[0] + 1);
        }
        runs
    }

    #[test]
    fn whole_words_go_first_and_then_the_emptiest() {
        // Word 0 has every other page free, word 1 all but one, 2 and 3 all.
        let at = |word: u64, bit: u64| FIRST_DATA_PAGE + word * 64 + bit;
        let mut free: Vec<_> = (0..32).map(|bit| at(0, 2 * bit)).collect();
        free.extend((1..64).map(|bit| at(1, bit)));
        free.extend((0..128).map(|bit| at(2, bit)));
        let mut pages = FreePages::new(at(4, 0), free);
        pages.open = 3; // used up; the search goes on from here
        let last: Vec<_> = (0..64).map(|bit| at(3, bit)).collect();
        for &pid in &last {
            pages.mark(pid, false);
        }
        assert!(pages.has_whole_words());
        let mut taken = Vec::new();
        pages.take(64, &mut taken);
        assert_eq!(taken, (0..64).map(|bit| at(2, bit)).collect::<Vec<_>>());
        assert!(!pages.has_whole_words());
        taken.clear();
        pages.take(63 + 32, &mut taken);
        assert_eq!(taken[..63], (1..64).map(|bit| at(1, bit)).collect::<Vec<_>>());
        assert_eq!(taken[63..], (0..32).map(|bit| at(0, 2 * bit)).collect::<Vec<_>>());
        assert_eq!(pages.len(), 0);
    }

    /// However many words are taken in a row, no part of the device gets much
    /// more of them than another.
    #[test]
    fn words_taken_in_a_row_are_spread_over_the_device() {
        const WORDS: usize = 200_000;
        let high_water = FIRST_DATA_PAGE + (WORDS * WORD_PAGES) as u64;
        let mut pages = FreePages::new(high_water, (FIRST_DATA_PAGE..high_water).collect());
        for count in [10, 40, 200, 1000] {
            let mut taken = Vec::new();
            pages.take(count * WORD_PAGES, &mut taken);
            assert!(runs(&taken).iter().all(|&run| run % WORD_PAGES == 0));
            let mut tenths = [0; 10];
            for pid in taken {
                tenths[(pid - FIRST_DATA_PAGE) as usize / (WORDS * WORD_PAGES / 10)] += 1;
            }
            let most = tenths.iter().max().unwrap() / WORD_PAGES;
            assert!(most <= count / 8 + 2, "{count} words: {most} in a tenth");
        }
    }

    /// Free words that lie together, as they do after the device was filled in
    /// order, are found quickly and still not used from one end.
    #[test]
    fn words_that_lie_together_are_found_quickly() {
        const WORDS: usize = 4 << 20;
        let high_water = FIRST_DATA_PAGE + (WORDS * WORD_PAGES) as u64;
        let start = high_water - high_water / 8;
        let mut pages = FreePages::new(high_water, (start..high_water).collect());
        let mut taken = Vec::new();
        let begin = std::time::Instant::now();
        pages.take(2000 * WORD_PAGES, &mut taken);
        // Word by word this took minutes.
        assert!(begin.elapsed().as_secs() < 5, "{:?}", begin.elapsed());
        let mut eighths = [0; 8];
        for pid in taken {
            eighths[((pid - start) * 8 / (high_water - start)) as usize] += 1;
        }
        let most = eighths.iter().max().unwrap() / WORD_PAGES;
        assert!(most < 500, "{most} of 2000 in an eighth: {eighths:?}");
    }

    /// Pages rewritten at random, over and over: what a round writes stays in
    /// large pieces, also when all of them lay scattered at first.
    #[test]
    fn rounds_of_rewrites_stay_in_large_pieces() {
        const LIVE: usize = 20_000;
        const ROUND: usize = LIVE / 4;
        let mut rng = ChaCha8Rng::seed_from_u64(7);
        let high_water = FIRST_DATA_PAGE + 4 * LIVE as u64;
        let mut free: Vec<_> = (FIRST_DATA_PAGE..high_water).collect();
        rand::seq::SliceRandom::shuffle(&mut free[..], &mut rng);
        let mut live = free.split_off(free.len() - LIVE);
        let mut pages = FreePages::new(high_water, free);
        for round in 0..300 {
            let mut taken = Vec::new();
            pages.take(ROUND, &mut taken);
            for &pid in &taken {
                let old = rng.r#gen::<usize>() % LIVE;
                pages.push(std::mem::replace(&mut live[old], pid));
            }
            taken.sort_unstable();
            let mean = taken.len() / runs(&taken).len();
            assert!(round < 50 || mean >= 8, "round {round}: {mean} pages per piece");
        }
    }
}
