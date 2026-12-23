//! A set of page ids as a bitmap in lazily allocated chunks: one bit per page
//! in the chunks it touches, so tens of millions of pages stay in the tens of
//! megabytes.

use crate::types::{FIRST_DATA_PAGE, PageId};

const CHUNK_WORDS: usize = 512;
const CHUNK_PAGES: u64 = CHUNK_WORDS as u64 * 64;

#[derive(Clone, Default, Debug)]
pub(crate) struct PageSet {
    chunks: Vec<Option<Box<[u64; CHUNK_WORDS]>>>,
    len: usize,
}

fn locate(pid: PageId) -> (usize, usize, u64) {
    let bit = pid % CHUNK_PAGES;
    ((pid / CHUNK_PAGES) as usize, (bit / 64) as usize, 1 << (bit % 64))
}

impl PageSet {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[cfg(test)]
    pub(crate) fn contains(&self, pid: PageId) -> bool {
        let (chunk, word, mask) = locate(pid);
        matches!(self.chunks.get(chunk), Some(Some(words)) if words[word] & mask != 0)
    }

    /// Returns whether `pid` was absent.
    pub(crate) fn insert(&mut self, pid: PageId) -> bool {
        let (chunk, word, mask) = locate(pid);
        if self.chunks.len() <= chunk {
            self.chunks.resize_with(chunk + 1, || None);
        }
        let words = self.chunks[chunk].get_or_insert_with(|| Box::new([0; CHUNK_WORDS]));
        let absent = words[word] & mask == 0;
        words[word] |= mask;
        self.len += usize::from(absent);
        absent
    }

    /// Returns whether `pid` was present.
    pub(crate) fn remove(&mut self, pid: PageId) -> bool {
        let (chunk, word, mask) = locate(pid);
        let Some(Some(words)) = self.chunks.get_mut(chunk) else {
            return false;
        };
        let present = words[word] & mask != 0;
        words[word] &= !mask;
        self.len -= usize::from(present);
        present
    }

    /// Ascending.
    pub(crate) fn iter(&self) -> impl Iterator<Item = PageId> + '_ {
        let chunks = self.chunks.iter().enumerate();
        chunks
            .filter_map(|(i, words)| Some((i, words.as_ref()?)))
            .flat_map(|(i, words)| {
                words.iter().enumerate().flat_map(move |(w, &bits)| {
                    let base = i as u64 * CHUNK_PAGES + w as u64 * 64;
                    let next = |bits: &u64| Some(bits & (bits - 1)).filter(|&rest| rest != 0);
                    std::iter::successors(Some(bits).filter(|&bits| bits != 0), next)
                        .map(move |bits| base + u64::from(bits.trailing_zeros()))
                })
            })
    }

    pub(crate) fn union_with(&mut self, other: &PageSet) {
        self.combine(other, |mine, theirs| mine | theirs);
    }

    pub(crate) fn subtract(&mut self, other: &PageSet) {
        self.combine(other, |mine, theirs| mine & !theirs);
    }

    fn combine(&mut self, other: &PageSet, op: impl Fn(u64, u64) -> u64) {
        if self.chunks.len() < other.chunks.len() {
            self.chunks.resize_with(other.chunks.len(), || None);
        }
        for (mine, theirs) in self.chunks.iter_mut().zip(&other.chunks) {
            let Some(theirs) = theirs else { continue };
            let mine = mine.get_or_insert_with(|| Box::new([0; CHUNK_WORDS]));
            for (mine, &theirs) in mine.iter_mut().zip(theirs.iter()) {
                let before = mine.count_ones() as usize;
                *mine = op(*mine, theirs);
                self.len = self.len - before + mine.count_ones() as usize;
            }
        }
    }

    /// Set the bit of every member in a free bitmap whose bit 0 is
    /// [`FIRST_DATA_PAGE`]; members past its end are ignored.
    pub(crate) fn mark_in_free_bitmap(&self, bitmap: &mut [u8]) {
        for (i, words) in self.chunks.iter().enumerate() {
            let words = words.iter().flat_map(|words| words.iter()).enumerate();
            for (w, &bits) in words.filter(|&(_, &bits)| bits != 0) {
                let base = i as u64 * CHUNK_PAGES + w as u64 * 64;
                let (bits, base) = match base.checked_sub(FIRST_DATA_PAGE) {
                    Some(bit) => (bits, bit),
                    None => (bits >> (FIRST_DATA_PAGE - base), 0),
                };
                let shifted = u128::from(bits) << (base % 8);
                let at = bitmap.iter_mut().skip((base / 8) as usize);
                for (byte, add) in at.zip(&shifted.to_le_bytes()[..9]) {
                    *byte |= add;
                }
            }
        }
    }
}

impl Extend<PageId> for PageSet {
    fn extend<I: IntoIterator<Item = PageId>>(&mut self, pids: I) {
        for pid in pids {
            self.insert(pid);
        }
    }
}

impl FromIterator<PageId> for PageSet {
    fn from_iter<I: IntoIterator<Item = PageId>>(pids: I) -> Self {
        let mut set = Self::default();
        set.extend(pids);
        set
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn behaves_like_a_btree_set() {
        let mut set = PageSet::default();
        let mut model = std::collections::BTreeSet::new();
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        for _ in 0..20_000 {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let pid = (x >> 20) % 200_000;
            if x >> 63 == 0 {
                assert_eq!(set.insert(pid), model.insert(pid));
            } else {
                assert_eq!(set.remove(pid), model.remove(&pid));
            }
            assert_eq!(set.contains(pid), model.contains(&pid));
        }
        assert_eq!(set.len(), model.len());
        assert!(set.iter().eq(model.iter().copied()));

        for pages in [150_000usize, 300_000] {
            let mut bitmap = vec![0u8; pages.div_ceil(8)];
            set.mark_in_free_bitmap(&mut bitmap);
            for bit in 0..pages {
                let member = model.contains(&(bit as PageId + FIRST_DATA_PAGE));
                assert_eq!(bitmap[bit / 8] >> (bit % 8) & 1 == 1, member);
            }
        }

        let other: PageSet = (0..250_000).step_by(7).collect();
        let mut union = set.clone();
        union.union_with(&other);
        assert_eq!(union.len(), union.iter().count());
        assert!((0..250_000).all(|p| union.contains(p) == (model.contains(&p) || p % 7 == 0)));
        union.subtract(&other);
        assert_eq!(union.len(), union.iter().count());
        assert!((0..250_000).all(|p| union.contains(p) == (model.contains(&p) && p % 7 != 0)));
    }
}
