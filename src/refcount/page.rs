//! The page that holds reference counts.
//!
//! Most counts are 0 or 1 and neighbours are alike, so a page has as many bits
//! per count as the largest of 64 neighbours needs, and none if all of them are
//! 0 or all are 1. How many blocks a page covers depends on that, see
//! [`crate::places`].
//!
//! ```text
//! type header
//!   0..8     first slot, in the shard's numbering
//!   8        slots (1, 2, 4 … 32)
//!   9        VERSION
//! payload
//!   0..      u16 per slot      where its words begin, in words
//!   then     u8 per 64 counts  bits per count, 0 = all are 0, ONES = all are 1
//!   then     from the next multiple of 8 on, the counts as u64 words: one word
//!            per 64 counts and bit
//! ```
//!
//! Integers are little-endian, and a count's lower bits come first. A slot is
//! 512 blocks: even with all 32 bits per count they take 2 KiB, so one slot
//! always fits.
//!
//! The header's `generation` is the highest LSN whose change is in the page: a
//! change that is not above it is there already.

use std::ops::Range;

use crate::error::{MetaDbError, Result};
use crate::page::{PAGE_PAYLOAD_SIZE, Page, PageHeader, PageType};
use crate::shard_keys::ShardKeys;
use crate::types::{Lsn, PageId};

/// Recorded in the page map's root as well, so that a shard in another format
/// is refused at open.
///
/// 1: 336 counts of 12 bytes. 2: this one.
pub(super) const VERSION: u8 = 2;

/// Blocks of the smallest page, and of one entry of the page table.
pub const SLOT_PBAS: usize = 512;
/// Slots of the largest page.
pub const GROUP_SLOTS: usize = 32;
/// Blocks of the largest page. They all belong to one shard.
pub const GROUP_PBAS: usize = SLOT_PBAS * GROUP_SLOTS;

/// The blocks a refcount shard is responsible for.
pub type RcKeys = ShardKeys<14>;

const _: () = assert!(RcKeys::GROUP == GROUP_PBAS as u64);

const RUN: usize = 64;
const SLOT_RUNS: usize = SLOT_PBAS / RUN;
/// The [`code_of`] each run in a group.
pub(super) const GROUP_RUNS: usize = GROUP_PBAS / RUN;
const ONES: u8 = 33;

/// What a page says about 64 counts: how many bits each has.
fn code_of(counts: &[u32]) -> u8 {
    match counts.iter().fold(0, |all, &count| all | count) {
        1 if counts.iter().all(|&count| count == 1) => ONES,
        all => (u32::BITS - all.leading_zeros()) as u8,
    }
}

fn words_of(code: u8) -> usize {
    if code == ONES { 0 } else { usize::from(code) }
}

fn words_at(slots: usize) -> usize {
    (slots * (2 + SLOT_RUNS)).next_multiple_of(8)
}

/// The codes of `counts`, whole slots.
pub(super) fn codes_of(counts: &[u32], codes: &mut [u8]) {
    for (counts, code) in counts.chunks_exact(RUN).zip(codes) {
        *code = code_of(counts);
    }
}

/// Bytes of payload for counts with these codes.
pub(super) fn size_of(codes: &[u8]) -> usize {
    let words: usize = codes.iter().map(|&code| words_of(code)).sum();
    words_at(codes.len() / SLOT_RUNS) + words * 8
}

/// The page for `counts`, those from slot `first` on. `codes` are theirs, and
/// must not be more than fit a page.
pub(super) fn page_of(first: usize, counts: &[u32], codes: &[u8], lsn: Lsn) -> Page {
    let slots = counts.len() / SLOT_PBAS;
    let mut page = Page::new(PageHeader {
        page_type: PageType::RefcountArray,
        version: crate::page::PAGE_VERSION,
        key_count: 0,
        flags: 0,
        generation: lsn,
        birth_lsn: 0,
    });
    let header = page.type_header_mut();
    header[..8].copy_from_slice(&(first as u64).to_le_bytes());
    header[8] = slots as u8;
    header[9] = VERSION;

    let (starts_and_codes, words) = page.payload_mut().split_at_mut(words_at(slots));
    let (starts, code_bytes) = starts_and_codes.split_at_mut(slots * 2);
    code_bytes[..codes.len()].copy_from_slice(codes);
    let mut at = 0;
    for (i, (counts, &code)) in counts.chunks_exact(RUN).zip(codes).enumerate() {
        if i % SLOT_RUNS == 0 {
            starts[i / SLOT_RUNS * 2..][..2].copy_from_slice(&(at as u16).to_le_bytes());
        }
        let width = words_of(code);
        pack(counts, width as u32, &mut words[at * 8..(at + width) * 8]);
        at += width;
    }
    page
}

/// Write 64 counts of `width` bits.
fn pack(counts: &[u32], width: u32, out: &mut [u8]) {
    if width == 0 {
        return;
    }
    let (mut word, mut used) = (0u64, 0);
    let mut out = out.chunks_exact_mut(8);
    for &count in counts {
        let count = u64::from(count);
        word |= count << used;
        used += width;
        if used >= u64::BITS {
            out.next().expect("a word per bit").copy_from_slice(&word.to_le_bytes());
            used -= u64::BITS;
            word = count >> (width - used);
        }
    }
}

/// Count number `i` of the ones in `words`.
#[inline]
fn unpack(words: &[u8], width: u32, i: usize) -> u32 {
    let word = |at: usize| u64::from_le_bytes(words[at * 8..at * 8 + 8].try_into().unwrap());
    let bit = i * width as usize;
    let (at, used) = (bit / 64, (bit % 64) as u32);
    let mut count = word(at) >> used;
    if used + width > u64::BITS {
        count |= word(at + 1) << (u64::BITS - used);
    }
    (count & ((1 << width) - 1)) as u32
}

/// Read access to a page.
pub(super) struct Counts<'a> {
    pid: PageId,
    first: usize,
    slots: usize,
    lsn: Lsn,
    payload: &'a [u8; PAGE_PAYLOAD_SIZE],
}

impl<'a> Counts<'a> {
    pub(super) fn of(page: &'a Page, pid: PageId) -> Result<Self> {
        let header = page.header()?;
        let type_header = page.type_header();
        let first = u64::from_le_bytes(type_header[..8].try_into().unwrap()) as usize;
        let slots = usize::from(type_header[8]);
        if header.page_type != PageType::RefcountArray
            || type_header[9] != VERSION
            || !slots.is_power_of_two()
            || slots > GROUP_SLOTS
            || first % slots != 0
        {
            return Err(MetaDbError::Corruption(format!(
                "page {pid} is not a page of reference counts: {:?} version {}, {slots} slots \
                 from {first} on",
                header.page_type, type_header[9],
            )));
        }
        Ok(Self {
            pid,
            first,
            slots,
            lsn: header.generation,
            payload: page.payload(),
        })
    }

    /// The highest LSN whose change is in the page.
    pub(super) fn lsn(&self) -> Lsn {
        self.lsn
    }

    /// The slots it covers.
    pub(super) fn slots(&self) -> Range<usize> {
        self.first..self.first + self.slots
    }

    fn code(&self, run: usize) -> u8 {
        self.payload[self.slots * 2 + run]
    }

    /// The words of `run`, given where they start.
    fn words(&self, start: usize, code: u8) -> Result<&'a [u8]> {
        let from = words_at(self.slots) + start * 8;
        if code > ONES {
            return Err(self.damaged());
        }
        self.payload.get(from..from + words_of(code) * 8).ok_or_else(|| self.damaged())
    }

    fn damaged(&self) -> MetaDbError {
        MetaDbError::Corruption(format!("page {} of reference counts makes no sense", self.pid))
    }

    /// The count of block `local`, in the shard's numbering.
    pub(super) fn get(&self, local: u64) -> Result<u32> {
        let index = (local as usize).wrapping_sub(self.first * SLOT_PBAS);
        if index >= self.slots * SLOT_PBAS {
            return Err(MetaDbError::Corruption(format!(
                "page {} has the reference counts of slots {:?}, not of block {local}",
                self.pid,
                self.slots(),
            )));
        }
        let run = index / RUN;
        let code = self.code(run);
        if code == 0 || code == ONES {
            return Ok(u32::from(code == ONES));
        }
        let slot = run / SLOT_RUNS;
        let start = u16::from_le_bytes([self.payload[slot * 2], self.payload[slot * 2 + 1]]);
        let before = slot * SLOT_RUNS..run;
        let start = usize::from(start) + before.map(|r| words_of(self.code(r))).sum::<usize>();
        Ok(unpack(self.words(start, code)?, u32::from(code), index % RUN))
    }

    /// All of them.
    pub(super) fn read_into(&self, counts: &mut [u32]) -> Result<()> {
        debug_assert_eq!(counts.len(), self.slots * SLOT_PBAS);
        let mut start = 0;
        for (run, counts) in counts.chunks_exact_mut(RUN).enumerate() {
            let code = self.code(run);
            let words = self.words(start, code)?;
            match code {
                0 => counts.fill(0),
                ONES => counts.fill(1),
                width => {
                    for (i, count) in counts.iter_mut().enumerate() {
                        *count = unpack(words, u32::from(width), i);
                    }
                }
            }
            start += words_of(code);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn round_trip(first: usize, counts: &[u32]) -> Option<Page> {
        let mut codes = vec![0; counts.len() / RUN];
        codes_of(counts, &mut codes);
        if size_of(&codes) > PAGE_PAYLOAD_SIZE {
            return None;
        }
        let page = page_of(first, counts, &codes, 42);
        let read = Counts::of(&page, 7).unwrap();
        assert_eq!(read.lsn(), 42);
        assert_eq!(read.slots(), first..first + counts.len() / SLOT_PBAS);
        let mut back = vec![9; counts.len()];
        read.read_into(&mut back).unwrap();
        assert_eq!(back, counts);
        for (i, &count) in counts.iter().enumerate() {
            assert_eq!(read.get((first * SLOT_PBAS + i) as u64).unwrap(), count, "{i}");
        }
        assert!(read.get(((first + read.slots) * SLOT_PBAS) as u64).is_err());
        assert!(first == 0 || read.get((first * SLOT_PBAS - 1) as u64).is_err());
        Some(page)
    }

    #[test]
    fn one_slot_always_fits_and_a_whole_group_of_zeros_and_ones() {
        assert!(round_trip(5, &[u32::MAX; SLOT_PBAS]).is_some());
        assert!(round_trip(64, &[1; GROUP_PBAS]).is_some());
        let mixed: Vec<u32> = (0..GROUP_PBAS as u32).map(|i| i % 2).collect();
        assert!(round_trip(32, &mixed).is_some());
        let three_bits: Vec<u32> = (0..GROUP_PBAS as u32).map(|i| i % 7).collect();
        assert!(round_trip(0, &three_bits).is_none());
        assert!(round_trip(0, &three_bits[..GROUP_PBAS / 2]).is_some());
    }

    #[test]
    fn a_page_of_something_else_is_refused() {
        let mut page = round_trip(4, &[1; SLOT_PBAS * 4]).unwrap();
        page.type_header_mut()[9] = 1;
        assert!(Counts::of(&page, 7).is_err());
        page.type_header_mut()[9] = VERSION;
        page.type_header_mut()[8] = 3;
        assert!(Counts::of(&page, 7).is_err());
        page.type_header_mut()[8] = 4;
        page.payload_mut()[8] = 200;
        let read = Counts::of(&page, 7).unwrap();
        assert!(read.get((4 * SLOT_PBAS) as u64).is_err());
        assert!(read.read_into(&mut [0; SLOT_PBAS * 4]).is_err());
    }

    proptest! {
        #[test]
        fn any_counts_come_back(
            slots in 0u32..6,
            first in 0usize..1000,
            runs in proptest::collection::vec((0u32..=32, any::<u64>()), 1..40),
        ) {
            use rand::{Rng, SeedableRng};
            let slots = 1usize << slots;
            let mut counts = Vec::with_capacity(slots * SLOT_PBAS);
            for (bits, seed) in runs.iter().cycle() {
                let mut rng = rand::rngs::StdRng::seed_from_u64(*seed);
                let max = ((1u64 << bits) - 1) as u32;
                counts.extend((0..RUN).map(|_| rng.gen_range(0..=max)));
                if counts.len() == slots * SLOT_PBAS {
                    break;
                }
            }
            round_trip(first * slots, &counts);
        }
    }
}
