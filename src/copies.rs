//! Content on a device that keeps several copies of everything, each of which
//! can be damaged by itself.
//!
//! The device does not notice: it has no checksums, and a read returns whichever
//! copy it picks. Whoever has a checksum does, and gets at the others with
//! `settle_copies` of [`PageBlockIo`](crate::page_store::PageBlockIo) and
//! [`JournalDevice`](crate::lifecycle_log::JournalDevice). For pages
//! [`PageStore`](crate::page_store::PageStore) does that; this here is for what is
//! larger than one call can settle, or has to be put together first.

use std::collections::BTreeMap;
use std::ops::Range;

use crate::config::PAGE_SIZE;
use crate::error::Result;
pub use crate::page_store::{ChooseCopy, Settled};

/// The most that one `settle_copies` may cover.
pub const MAX_SETTLE_BYTES: usize = 1 << 20;

/// With more blocks than this that the copies have differently, not every mixture
/// of them is tried.
const MAX_MIXED_BLOCKS: usize = 10;

/// `settle_copies` of a device: offset, length, choice.
pub type SettleCopies<'a> =
    dyn Fn(u64, usize, &mut ChooseCopy<'_>) -> Result<Option<Settled>> + 'a;

/// A range as all copies have it, in blocks of [`PAGE_SIZE`]. Which copy has
/// what does not matter: two blocks need not be on the same disks.
#[derive(Clone, Debug, Default)]
pub struct Versions {
    data: Vec<u8>,
    /// What else there is, by block.
    others: BTreeMap<usize, Vec<Vec<u8>>>,
}

impl Versions {
    /// Read `len` bytes from `offset` on. `None`: there is nothing to choose from.
    pub fn read(settle: &SettleCopies<'_>, offset: u64, len: usize) -> Result<Option<Self>> {
        let mut versions = Self::default();
        while versions.data.len() < len {
            let at = versions.data.len();
            let mut read = false;
            settle(
                offset + at as u64,
                (len - at).min(MAX_SETTLE_BYTES),
                &mut |copies| {
                    read = !copies.is_empty();
                    versions.push(copies);
                    None
                },
            )?;
            if !read {
                return Ok(None);
            }
        }
        Ok(Some(versions))
    }

    /// What is there once only.
    pub fn single(data: Vec<u8>) -> Self {
        Self {
            data,
            others: BTreeMap::new(),
        }
    }

    fn push(&mut self, copies: &[&[u8]]) {
        let Some((first, others)) = copies.split_first() else {
            return;
        };
        let start = self.data.len() / PAGE_SIZE;
        for other in others {
            if other == first {
                continue;
            }
            let blocks = first.chunks(PAGE_SIZE).zip(other.chunks(PAGE_SIZE));
            for (i, (a, b)) in blocks.enumerate().filter(|(_, (a, b))| a != b) {
                debug_assert_eq!(a.len(), b.len());
                let known = self.others.entry(start + i).or_default();
                if !known.iter().any(|block| block == b) {
                    known.push(b.to_vec());
                }
            }
        }
        self.data.extend_from_slice(first);
    }

    pub fn append(&mut self, mut more: Self) {
        let start = self.data.len() / PAGE_SIZE;
        self.data.append(&mut more.data);
        let others = more.others.into_iter();
        self.others.extend(others.map(|(i, blocks)| (start + i, blocks)));
    }

    pub fn blocks(&self) -> usize {
        self.data.len() / PAGE_SIZE
    }

    /// `blocks` as one of the copies has them.
    pub fn one(&self, blocks: Range<usize>) -> &[u8] {
        &self.data[blocks.start * PAGE_SIZE..blocks.end * PAGE_SIZE]
    }

    /// Everything that a copy has for block `i`.
    pub fn of_block(&self, i: usize) -> impl Iterator<Item = &[u8]> {
        let others = self.others.get(&i).into_iter().flatten();
        std::iter::once(self.one(i..i + 1)).chain(others.map(Vec::as_slice))
    }

    /// Whether the copies have the same in all of `blocks`.
    pub fn same(&self, blocks: Range<usize>) -> bool {
        self.others.range(blocks).next().is_none()
    }

    /// What `is_good`, of all that the copies could mean for `blocks`: a write that
    /// was going on when everything stopped may have reached one block here and
    /// another there.
    pub fn find(
        &self,
        blocks: Range<usize>,
        is_good: &mut dyn FnMut(&[u8]) -> bool,
    ) -> Option<Vec<u8>> {
        let mut content = self.one(blocks.clone()).to_vec();
        if is_good(&content) {
            return Some(content);
        }
        let mixed: Vec<(usize, &Vec<Vec<u8>>)> = self
            .others
            .range(blocks.clone())
            .map(|(&i, others)| (i - blocks.start, others))
            .collect();
        let put = |content: &mut [u8], which: usize, version: usize| {
            let (i, others) = mixed[which];
            let from = match version {
                0 => self.one(blocks.start + i..blocks.start + i + 1),
                n => &others[n - 1],
            };
            content[i * PAGE_SIZE..][..PAGE_SIZE].copy_from_slice(from);
        };
        let versions = mixed.iter().map(|(_, others)| others.len() + 1);
        for version in 1..versions.clone().max().unwrap_or(1) {
            for (which, count) in versions.clone().enumerate() {
                put(&mut content, which, version.min(count - 1));
            }
            if is_good(&content) {
                return Some(content);
            }
        }
        if mixed.len() > MAX_MIXED_BLOCKS {
            return None;
        }
        let mut chosen = vec![0; mixed.len()];
        (0..mixed.len()).for_each(|which| put(&mut content, which, 0));
        loop {
            // The next one, counted like a number with a digit per block.
            let which = chosen
                .iter()
                .zip(versions.clone())
                .position(|(&version, count)| version + 1 < count)?;
            for i in 0..which {
                chosen[i] = 0;
                put(&mut content, i, 0);
            }
            chosen[which] += 1;
            put(&mut content, which, chosen[which]);
            if is_good(&content) {
                return Some(content);
            }
        }
    }

    /// Make every copy hold `content`, which [`Self::find`] found for the blocks
    /// from `first` on; `offset` is where on the device that is. Returns how many
    /// blocks were written; they are durable after a flush.
    pub fn settle(
        &self,
        settle: &SettleCopies<'_>,
        offset: u64,
        first: usize,
        content: &[u8],
    ) -> Result<usize> {
        let mut written = 0;
        for (&i, _) in self.others.range(first..first + content.len() / PAGE_SIZE) {
            let at = (i - first) * PAGE_SIZE;
            let want = &content[at..at + PAGE_SIZE];
            let settled = settle(offset + at as u64, PAGE_SIZE, &mut |copies| {
                copies.iter().position(|copy| *copy == want)
            })?;
            written += settled.map_or(0, |settled| settled.rewritten);
        }
        Ok(written)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(byte: u8) -> Vec<u8> {
        vec![byte; PAGE_SIZE]
    }

    fn versions(copies: &[&[u8]]) -> Versions {
        let copies: Vec<Vec<u8>> = copies
            .iter()
            .map(|copy| copy.iter().flat_map(|&byte| block(byte)).collect())
            .collect();
        let copies: Vec<&[u8]> = copies.iter().map(Vec::as_slice).collect();
        let mut versions = Versions::default();
        versions.push(&copies);
        versions
    }

    fn find(versions: &Versions, want: &[u8]) -> bool {
        let want: Vec<u8> = want.iter().flat_map(|&byte| block(byte)).collect();
        let found = versions.find(0..versions.blocks(), &mut |content| content == want);
        found.is_some_and(|found| found == want)
    }

    #[test]
    fn every_mixture_of_the_copies_is_found_and_nothing_else() {
        let versions = versions(&[&[1, 2, 3, 4], &[1, 5, 3, 6], &[1, 7, 3, 4]]);
        assert!(versions.same(0..1) && versions.same(2..3) && !versions.same(0..2));
        for b in [2, 5, 7] {
            for d in [4, 6] {
                assert!(find(&versions, &[1, b, 3, d]), "{b} {d}");
            }
        }
        assert!(!find(&versions, &[1, 4, 3, 2]));
        assert!(!find(&versions, &[2, 2, 3, 4]));
    }

    #[test]
    fn a_whole_copy_is_found_however_much_differs() {
        let (a, b) = (vec![1; 40], vec![2; 40]);
        let versions = versions(&[&a, &b]);
        assert!(find(&versions, &a) && find(&versions, &b));
    }
}
