//! A device in memory that keeps two copies of everything, like a mirror of two
//! disks. Each copy can be damaged by itself, a read gets one or the other, and a
//! crash loses any of the writes that were not flushed, in each copy by itself.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parking_lot::Mutex;
use rand::{Rng, RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;

use crate::config::PAGE_SIZE;
use crate::error::Result;
use crate::lifecycle_log::JournalDevice;
use crate::page_store::{ChooseCopy, PageBlockIo, Settled};

const BLOCK: usize = PAGE_SIZE;

pub struct TwoCopies {
    state: Mutex<State>,
}

struct State {
    copies: [Vec<u8>; 2],
    /// Of every block written since the last flush, by copy: what was there then.
    unflushed: BTreeMap<(usize, usize), Vec<u8>>,
    /// Decides which copy a read gets.
    rng: ChaCha8Rng,
    /// The disk of this copy is missing.
    missing: Option<usize>,
    /// Blocks that the disk of this copy cannot read, until they are written.
    unreadable: BTreeSet<(usize, usize)>,
    /// Take an image as a crash would leave it after that many writes and flushes.
    crash_after: Option<usize>,
    image: Option<Arc<TwoCopies>>,
}

/// What can happen to a block of one copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Damage {
    Bit,
    Garbage,
    Zeros,
    /// Another block was written there.
    Other(usize),
}

impl TwoCopies {
    pub fn new(blocks: usize, seed: u64) -> Arc<Self> {
        Self::of([vec![0; blocks * BLOCK], vec![0; blocks * BLOCK]], seed)
    }

    fn of(copies: [Vec<u8>; 2], seed: u64) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                copies,
                unflushed: BTreeMap::new(),
                rng: ChaCha8Rng::seed_from_u64(seed),
                missing: None,
                unreadable: BTreeSet::new(),
                crash_after: None,
                image: None,
            }),
        })
    }

    /// The part from block `start` on as a device of its own.
    pub fn window(self: &Arc<Self>, start: usize, blocks: usize) -> Arc<Window> {
        Arc::new(Window {
            device: self.clone(),
            start: start * BLOCK,
            len: blocks * BLOCK,
        })
    }

    /// Another device with the same in it, nothing lost.
    pub fn fork(&self) -> Arc<Self> {
        let mut state = self.state.lock();
        let seed = state.rng.next_u64();
        Self::of(state.copies.clone(), seed)
    }

    pub fn block(&self, copy: usize, block: usize) -> Vec<u8> {
        self.state.lock().copies[copy][block * BLOCK..][..BLOCK].to_vec()
    }

    /// Overwrite one copy of a block, durably.
    pub fn put(&self, copy: usize, block: usize, content: &[u8]) {
        let mut state = self.state.lock();
        state.copies[copy][block * BLOCK..][..BLOCK].copy_from_slice(content);
        state.unflushed.remove(&(copy, block));
    }

    pub fn damage(&self, copy: usize, block: usize, damage: Damage) {
        let mut content = self.block(copy, block);
        let mut state = self.state.lock();
        match damage {
            Damage::Bit => content[state.rng.gen_range(0..BLOCK)] ^= 1 << state.rng.gen_range(0..8),
            Damage::Garbage => state.rng.fill_bytes(&mut content),
            Damage::Zeros => content.fill(0),
            Damage::Other(other) => {
                content.copy_from_slice(&state.copies[copy][other * BLOCK..][..BLOCK]);
            }
        }
        drop(state);
        self.put(copy, block, &content);
    }

    pub fn is_same(&self, block: usize) -> bool {
        self.block(0, block) == self.block(1, block)
    }

    pub fn set_missing(&self, copy: Option<usize>) {
        self.state.lock().missing = copy;
    }

    pub fn set_unreadable(&self, copy: usize, block: usize) {
        self.state.lock().unreadable.insert((copy, block));
    }

    pub fn unreadable(&self) -> usize {
        self.state.lock().unreadable.len()
    }

    /// Take an image as a crash would leave it, `operations` from now.
    pub fn crash_after(&self, operations: usize) {
        let mut state = self.state.lock();
        state.crash_after = Some(operations);
        state.image = None;
    }

    /// The image, once it was taken.
    pub fn crashed(&self) -> Option<Arc<Self>> {
        self.state.lock().image.clone()
    }

    /// What a crash now would leave.
    pub fn crash(&self) -> Arc<Self> {
        self.state.lock().crash()
    }

    fn write(&self, at: usize, data: &[u8]) {
        let mut state = self.state.lock();
        for (i, block) in data.chunks(BLOCK).enumerate() {
            state.tick();
            for copy in 0..2 {
                state.write_copy(copy, at / BLOCK + i, block);
            }
        }
    }

    fn flush(&self) {
        let mut state = self.state.lock();
        state.tick();
        state.unflushed.clear();
    }

    fn read(&self, at: usize, buf: &mut [u8]) -> Result<()> {
        let mut state = self.state.lock();
        for (i, block) in buf.chunks_mut(BLOCK).enumerate() {
            let copy = state.rng.gen_range(0..2);
            let copy = state.missing.map_or(copy, |missing| 1 - missing);
            let at = at + i * BLOCK;
            let copy = state.one_that_reads(copy, at / BLOCK)?;
            block.copy_from_slice(&state.copies[copy][at..][..block.len()]);
        }
        Ok(())
    }

    fn settle(
        &self,
        at: usize,
        len: usize,
        choose: &mut ChooseCopy<'_>,
    ) -> Result<Option<Settled>> {
        assert!(at % BLOCK == 0 && len % BLOCK == 0 && len <= crate::copies::MAX_SETTLE_BYTES);
        let mut state = self.state.lock();
        let present: Vec<usize> = (0..2).filter(|&copy| state.missing != Some(copy)).collect();
        // What cannot be read comes from the other copy.
        let blocks = at / BLOCK..(at + len) / BLOCK;
        let view = |&copy: &usize| -> Result<Vec<u8>> {
            let mut view = Vec::with_capacity(len);
            for i in blocks.clone() {
                let from = state.one_that_reads(copy, i)?;
                view.extend_from_slice(&state.copies[from][i * BLOCK..][..BLOCK]);
            }
            Ok(view)
        };
        let mut views = present.iter().map(view).collect::<Result<Vec<_>>>()?;
        let copies: Vec<&[u8]> = views.iter().map(Vec::as_slice).collect();
        let Some(chosen) = choose(&copies) else {
            return Ok(None);
        };
        let data = views.swap_remove(chosen);
        let mut rewritten = 0;
        for copy in present {
            for (i, content) in blocks.clone().zip(data.chunks(BLOCK)) {
                let is_same = state.copies[copy][i * BLOCK..][..BLOCK] == *content;
                if !is_same || state.unreadable.contains(&(copy, i)) {
                    rewritten += 1;
                    state.write_copy(copy, i, content);
                }
            }
        }
        Ok(Some(Settled { data, rewritten }))
    }
}

impl State {
    /// `copy` of `block`, or the other one if it has to be.
    fn one_that_reads(&self, copy: usize, block: usize) -> Result<usize> {
        let reads = |copy: &usize| {
            self.missing != Some(*copy) && !self.unreadable.contains(&(*copy, block))
        };
        let error = || std::io::Error::other(format!("no disk can read block {block}"));
        Ok([copy, 1 - copy].into_iter().find(reads).ok_or_else(error)?)
    }

    fn write_copy(&mut self, copy: usize, block: usize, data: &[u8]) {
        if self.missing == Some(copy) {
            return;
        }
        self.unreadable.remove(&(copy, block));
        let content = &mut self.copies[copy][block * BLOCK..][..data.len()];
        self.unflushed
            .entry((copy, block))
            .or_insert_with(|| content.to_vec());
        content.copy_from_slice(data);
    }

    fn tick(&mut self) {
        match &mut self.crash_after {
            Some(0) => {
                self.crash_after = None;
                self.image = Some(self.crash());
            }
            Some(left) => *left -= 1,
            None => {}
        }
    }

    fn crash(&mut self) -> Arc<TwoCopies> {
        let mut copies = self.copies.clone();
        // From nothing to everything may have arrived.
        let arrived = f64::from(self.rng.gen_range(0..=4)) / 4.0;
        for ((copy, block), before) in &self.unflushed {
            if !self.rng.gen_bool(arrived) {
                copies[*copy][block * BLOCK..][..BLOCK].copy_from_slice(before);
            }
        }
        TwoCopies::of(copies, self.rng.next_u64())
    }
}

/// Part of a [`TwoCopies`].
pub struct Window {
    device: Arc<TwoCopies>,
    start: usize,
    len: usize,
}

impl Window {
    fn at(&self, offset: usize, len: usize) -> usize {
        assert!(offset + len <= self.len, "{offset} {len} {}", self.len);
        self.start + offset
    }
}

impl PageBlockIo for Window {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.device.read(self.at(offset as usize, buf.len()), buf)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<()> {
        self.device.write(self.at(offset as usize, buf.len()), buf);
        Ok(())
    }

    fn flush(&self) -> Result<()> {
        self.device.flush();
        Ok(())
    }

    fn capacity_bytes(&self) -> u64 {
        self.len as u64
    }

    fn settle_copies(
        &self,
        offset: u64,
        len: usize,
        choose: &mut ChooseCopy<'_>,
    ) -> Result<Option<Settled>> {
        self.device.settle(self.at(offset as usize, len), len, choose)
    }

    fn copies(&self) -> usize {
        2
    }
}

impl JournalDevice for Window {
    fn block_count(&self) -> u64 {
        (self.len / BLOCK) as u64
    }

    fn read_blocks(&self, idx: u64, buf: &mut [u8]) -> Result<()> {
        self.read_at(idx * BLOCK as u64, buf)
    }

    fn write_block(&self, idx: u64, buf: &[u8]) -> Result<()> {
        self.write_at(idx * BLOCK as u64, buf)
    }

    fn flush(&self) -> Result<()> {
        self.device.flush();
        Ok(())
    }

    fn settle_copies(
        &self,
        idx: u64,
        count: u64,
        choose: &mut ChooseCopy<'_>,
    ) -> Result<Option<Settled>> {
        PageBlockIo::settle_copies(self, idx * BLOCK as u64, count as usize * BLOCK, choose)
    }

    fn copies(&self) -> usize {
        2
    }
}
