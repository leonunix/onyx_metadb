//! Block-granular ring lifecycle journal (device-backed).
//!
//! The [file journal](super::journal) uses a directory of append-only segment
//! files: `readdir` enumeration, `create_new` segments, byte `append`, torn-tail
//! `set_len` truncation. None of that exists on a raw block window (onyx over a
//! chunklet LogicalDisk), so this module reconstructs the same semantics as a
//! fixed ring of 4 KiB blocks.
//!
//! # Layout
//!
//! The ring is `block_count` contiguous 4 KiB blocks. Each record occupies a
//! run of `ceil((WAL_HEADER_SIZE + body) / BLOCK_SIZE)` consecutive blocks
//! (wrapping the ring boundary), holding the same `seq(8)|len(4)|crc32c(4)|body`
//! frame as the file journal, zero-padded to the block boundary. The checksum in
//! there covers the body only, so if there is room behind it, a checksum of the
//! header and of the block it is in follows ([`header_check`]; the one of older
//! versions does not say the block, or there are zeros). Records are
//! written at strictly increasing `seq` (globally monotonic, starting at 1);
//! `seq == 0` marks a never-written block.
//!
//! # The one semantic difference from the file journal
//!
//! **Append never rewrites an already-published block.** The file version can
//! lean on the filesystem journal to make an in-place tail rewrite crash-safe;
//! a raw block has no such backstop, so a torn rewrite of a durable block would
//! lose an already-`ack`ed record. Here every append writes only *free* blocks
//! `[tail, tail+run)` and then flushes; live blocks `[head, tail)` are never
//! touched. A crash mid-append leaves a torn run whose CRC (or missing
//! continuation) fails on replay — and that record was never acked, so losing
//! it is correct.
//!
//! # Recovery
//!
//! `head` (the prune boundary, persisted as `manifest.journal_ring_head`) is
//! where the oldest un-pruned record starts. Replay walks records from `head`
//! with strictly-`+1` `seq` contiguity; the first block that is zero
//! (`seq == 0`), fails CRC, or breaks contiguity is the tail. `tail` itself is
//! never persisted — it is rediscovered by this scan.
//!
//! # Several copies
//!
//! On a device that keeps copies a block can be damaged in one of them only, and
//! after a crash the last record may be in one of them only. So a record is what
//! any of them has ([`Versions`]), and the first thing after a restart is to make
//! them the same ([`RingJournal::recover`]): else a second crash could end the
//! journal elsewhere. That also looks for records behind the tail. None is ever
//! written before the one in front of it is durable, so if there is one, what
//! ended the journal was damage.

use std::collections::VecDeque;
use std::ops::RangeInclusive;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::config::PAGE_SIZE;
use crate::copies::{ChooseCopy, Settled, Versions};
use crate::error::{MetaDbError, Result};

use super::journal::LifecycleRecord;
use super::record::{WAL_HEADER_SIZE, WAL_MAX_BODY, encode as encode_frame};

/// Ring block size. Matches the page size so the underlying device (a chunklet
/// LogicalDisk window, min IO 4 KiB) sees aligned block IO.
pub const BLOCK_SIZE: usize = PAGE_SIZE;

/// A fixed window of contiguous 4 KiB blocks backing a [`RingJournal`].
/// Offsets are block indices within the window; the onyx adapter adds the
/// journal region's base offset within the meta LogicalDisk.
pub trait JournalDevice: Send + Sync {
    /// Number of 4 KiB blocks in the window.
    fn block_count(&self) -> u64;
    /// Read consecutive blocks from `idx` on into `buf` (whole [`BLOCK_SIZE`]s).
    fn read_blocks(&self, idx: u64, buf: &mut [u8]) -> Result<()>;
    /// Write `buf` (exactly [`BLOCK_SIZE`] bytes) to block `idx`.
    fn write_block(&self, idx: u64, buf: &[u8]) -> Result<()>;
    /// Durability fence — every prior `write_block` is durable on return.
    fn flush(&self) -> Result<()>;
    /// Read all copies of `count` blocks from `idx` on and make them the same, see
    /// [`PageBlockIo::settle_copies`](crate::page_store::PageBlockIo::settle_copies).
    fn settle_copies(
        &self,
        _idx: u64,
        _count: u64,
        _choose: &mut ChooseCopy<'_>,
    ) -> Result<Option<Settled>> {
        Ok(None)
    }
    /// How many copies [`Self::settle_copies`] has to choose from when no disk is
    /// missing.
    fn copies(&self) -> usize {
        1
    }
}

/// In-memory [`JournalDevice`] for tests / embedded use.
pub struct MemJournalDevice {
    blocks: Mutex<Vec<u8>>,
    block_count: u64,
}

impl MemJournalDevice {
    pub fn new(block_count: u64) -> Self {
        Self {
            blocks: Mutex::new(vec![0u8; (block_count as usize) * BLOCK_SIZE]),
            block_count,
        }
    }

    /// A second device holding what this one does now, and `other` as it is at
    /// that same moment.
    pub fn copy_with<T>(&self, other: impl FnOnce() -> T) -> (Self, T) {
        let blocks = self.blocks.lock();
        let other = other();
        let copy = Self {
            blocks: Mutex::new(blocks.clone()),
            block_count: self.block_count,
        };
        (copy, other)
    }
}

impl JournalDevice for MemJournalDevice {
    fn block_count(&self) -> u64 {
        self.block_count
    }

    fn read_blocks(&self, idx: u64, buf: &mut [u8]) -> Result<()> {
        debug_assert_eq!(buf.len() % BLOCK_SIZE, 0);
        let off = (idx as usize) * BLOCK_SIZE;
        let blocks = self.blocks.lock();
        if off + buf.len() > blocks.len() {
            return Err(MetaDbError::InvalidArgument(format!(
                "ring block {idx} out of range ({} blocks)",
                self.block_count
            )));
        }
        buf.copy_from_slice(&blocks[off..off + buf.len()]);
        Ok(())
    }

    fn write_block(&self, idx: u64, buf: &[u8]) -> Result<()> {
        debug_assert_eq!(buf.len(), BLOCK_SIZE);
        let off = (idx as usize) * BLOCK_SIZE;
        let mut blocks = self.blocks.lock();
        if off + BLOCK_SIZE > blocks.len() {
            return Err(MetaDbError::InvalidArgument(format!(
                "ring block {idx} out of range ({} blocks)",
                self.block_count
            )));
        }
        blocks[off..off + BLOCK_SIZE].copy_from_slice(buf);
        Ok(())
    }

    fn flush(&self) -> Result<()> {
        Ok(())
    }
}

/// Number of blocks a record with `body_len` bytes occupies.
fn run_blocks(body_len: usize) -> u64 {
    let total = WAL_HEADER_SIZE + body_len;
    total.div_ceil(BLOCK_SIZE) as u64
}

/// Parse a frame header out of the first block of a record run.
/// Returns `(seq, body_len, crc)`. `seq == 0` signals a never-written block.
fn parse_header(block: &[u8]) -> (u64, u32, u32) {
    let seq = u64::from_le_bytes(block[0..8].try_into().unwrap());
    let len = u32::from_le_bytes(block[8..12].try_into().unwrap());
    let crc = u32::from_le_bytes(block[12..16].try_into().unwrap());
    (seq, len, crc)
}

/// What follows the body of a record: that its number is right and that it belongs to
/// block `place`, neither of which its checksum says. A damaged number could replay an
/// old record again. One in the wrong place could look like proof that it was durable,
/// although it was being written when everything stopped.
fn header_check(header: &[u8], place: u64) -> [u8; 8] {
    let crc = crc32c::crc32c(&header[..WAL_HEADER_SIZE]);
    check_field(crc32c::crc32c_append(crc, &place.to_le_bytes()), *b"HERE")
}

/// [`header_check`] in records from before 2026-12-29, which do not say their place.
fn header_check_without_place(header: &[u8]) -> [u8; 8] {
    check_field(crc32c::crc32c(&header[..WAL_HEADER_SIZE]), *b"HEAD")
}

fn check_field(crc: u32, kind: [u8; 4]) -> [u8; 8] {
    (u64::from(crc) << 32 | u64::from(u32::from_le_bytes(kind))).to_le_bytes()
}

/// Whether `content`, whole blocks from block `place` on, is a record that did not
/// change since it was written, there.
fn is_whole(content: &[u8], place: u64) -> bool {
    let (_, len, crc) = parse_header(content);
    let end = WAL_HEADER_SIZE + len as usize;
    crc32c::crc32c(&content[WAL_HEADER_SIZE..end]) == crc
        && content.get(end..end + 8).is_none_or(|check| {
            check == header_check(content, place)
                || check == header_check_without_place(content)
                || check == [0; 8]
        })
}

/// Reads the ring forwards from `head`, ahead of its user: a restart may have to
/// walk all of it.
struct ReadAhead<'a> {
    device: &'a dyn JournalDevice,
    block_count: u64,
    head: u64,
    /// What `buf` holds: blocks from `start` on, counted from `head`.
    start: u64,
    buf: Versions,
    /// Blocks to read at once when more are needed.
    ahead: u64,
}

/// A record as one of the copies has it.
struct Record {
    seq: u64,
    /// Blocks it takes.
    run: u64,
    /// All of them.
    content: Vec<u8>,
    body_len: usize,
    /// Whether the copies have the same there.
    same: bool,
}

impl Record {
    fn body(&self) -> &[u8] {
        &self.content[WAL_HEADER_SIZE..WAL_HEADER_SIZE + self.body_len]
    }
}

impl<'a> ReadAhead<'a> {
    const MAX_AHEAD: u64 = 1024;

    fn new(device: &'a dyn JournalDevice, block_count: u64, head: u64) -> Self {
        Self {
            device,
            block_count,
            head,
            start: 0,
            buf: Versions::default(),
            ahead: 1,
        }
    }

    /// The `count` blocks that start `offset` blocks after `head`: where to look
    /// for them in what is returned. All of them must be within one lap.
    fn blocks(&mut self, offset: u64, count: u64) -> Result<(&Versions, usize)> {
        let held = self.start..self.start + self.buf.blocks() as u64;
        if offset < held.start || offset + count > held.end {
            let ahead = self.ahead.max(count).min(self.block_count - offset);
            self.ahead = (self.ahead * 8).min(Self::MAX_AHEAD);
            if let Err(error) = self.fill(offset, ahead) {
                if ahead == count {
                    return Err(error);
                }
                // It may be a block that nobody asked for.
                self.ahead = 1;
                self.fill(offset, count)?;
            }
        }
        Ok((&self.buf, (offset - self.start) as usize))
    }

    fn fill(&mut self, offset: u64, count: u64) -> Result<()> {
        self.start = offset;
        self.buf = Versions::default();
        let from = (self.head + offset) % self.block_count;
        let to_ring_end = count.min(self.block_count - from);
        let mut buf = self.read(from, to_ring_end)?;
        if count > to_ring_end {
            buf.append(self.read(0, count - to_ring_end)?);
        }
        self.buf = buf;
        Ok(())
    }

    fn read(&self, idx: u64, count: u64) -> Result<Versions> {
        let len = count as usize * BLOCK_SIZE;
        if self.device.copies() > 1 {
            let settle = |offset: u64, len: usize, choose: &mut ChooseCopy<'_>| {
                let (idx, count) = (offset / BLOCK_SIZE as u64, len / BLOCK_SIZE);
                self.device.settle_copies(idx, count as u64, choose)
            };
            if let Some(versions) = Versions::read(&settle, idx * BLOCK_SIZE as u64, len)? {
                return Ok(versions);
            }
        }
        let mut data = vec![0; len];
        self.device.read_blocks(idx, &mut data)?;
        Ok(Versions::single(data))
    }

    /// The record that starts `offset` blocks after `head`, if its number is one of
    /// `wanted`: the latest if the copies have different ones. `None`: no copy has it
    /// whole.
    fn record(&mut self, offset: u64, wanted: RangeInclusive<u64>) -> Result<Option<Record>> {
        let room = self.block_count - offset;
        let place = (self.head + offset) % self.block_count;
        let (blocks, at) = self.blocks(offset, 1)?;
        let mut headers: Vec<(u64, usize)> = blocks
            .of_block(at)
            .map(parse_header)
            // 0: a never-written block. Another number than the next: from a prior
            // lap. A length that cannot be: torn, and no record is empty.
            .filter(|&(seq, len, _)| {
                seq != 0
                    && wanted.contains(&seq)
                    && (1..=WAL_MAX_BODY).contains(&(len as usize))
                    && run_blocks(len as usize) <= room
            })
            .map(|(seq, len, _)| (seq, len as usize))
            .collect();
        headers.sort_unstable_by(|a, b| b.cmp(a));
        headers.dedup();
        for (seq, body_len) in headers {
            let run = run_blocks(body_len);
            let (blocks, at) = self.blocks(offset, run)?;
            let range = at..at + run as usize;
            let is_it = &mut |content: &[u8]| {
                let (found, len, _) = parse_header(content);
                (found, len as usize) == (seq, body_len) && is_whole(content, place)
            };
            if let Some(content) = blocks.find(range.clone(), is_it) {
                return Ok(Some(Record {
                    seq,
                    run,
                    content,
                    body_len,
                    same: blocks.same(range),
                }));
            }
        }
        Ok(None)
    }

    /// Make all copies hold `record`, which [`Self::record`] found at `offset`.
    fn settle(&mut self, offset: u64, record: &Record) -> Result<()> {
        let (device, head, block_count) = (self.device, self.head, self.block_count);
        // One block at a time, so none of these goes around the end.
        let settle = |offset: u64, len: usize, choose: &mut ChooseCopy<'_>| {
            let idx = (head + offset / BLOCK_SIZE as u64) % block_count;
            device.settle_copies(idx, (len / BLOCK_SIZE) as u64, choose)
        };
        let (blocks, at) = self.blocks(offset, record.run)?;
        blocks.settle(&settle, offset * BLOCK_SIZE as u64, at, &record.content)?;
        Ok(())
    }
}

/// What a walk over the ring found.
#[derive(Default)]
struct Scan {
    /// Number and length in blocks of every record.
    records: VecDeque<(u64, u64)>,
    max_seq: u64,
    /// Blocks up to the tail.
    walked: u64,
}

/// Walk records from `head` with `+1` seq contiguity, invoking `on_record` for
/// each valid record with the blocks in front of it. Stops at the tail
/// (zero/torn/discontiguous block) or after a full lap. The first one is the one
/// after `durable_seq`, or an old one: the head is where that comes next.
fn scan_from<F>(ring: &mut ReadAhead<'_>, durable_seq: u64, on_record: F) -> Result<Scan>
where
    F: FnMut(&mut ReadAhead<'_>, u64, Record) -> Result<()>,
{
    match first_record(ring, durable_seq)? {
        Some(first) => scan_on(ring, first, on_record),
        None => Ok(Scan::default()),
    }
}

/// The number of the record at the head. The copies can have different ones there: an
/// old one where the newest has not come to all of them, or one that a disk has put in
/// the wrong place. From the right one it goes on the furthest.
fn first_record(ring: &mut ReadAhead<'_>, durable_seq: u64) -> Result<Option<u64>> {
    let mut found = Vec::new();
    let mut most = durable_seq + 1;
    while let Some(record) = ring.record(0, 1..=most)? {
        found.push(record.seq);
        most = record.seq - 1;
    }
    if found.len() < 2 {
        return Ok(found.pop());
    }
    let mut best = None;
    for first in found {
        let scan = scan_on(ring, first, |_, _, _| Ok(()))?;
        best = best.max(Some((scan.max_seq, scan.walked, first)));
    }
    Ok(best.map(|(_, _, first)| first))
}

/// [`scan_from`], with `first` as the number of the first record.
fn scan_on<F>(ring: &mut ReadAhead<'_>, first: u64, mut on_record: F) -> Result<Scan>
where
    F: FnMut(&mut ReadAhead<'_>, u64, Record) -> Result<()>,
{
    let mut scan = Scan::default();
    while scan.walked < ring.block_count {
        let expected = scan.records.back().map_or(first, |&(seq, _)| seq + 1);
        let expected = expected..=expected;
        let Some(record) = ring.record(scan.walked, expected)? else {
            break;
        };
        let (seq, run) = (record.seq, record.run);
        on_record(ring, scan.walked, record)?;
        scan.max_seq = seq;
        scan.records.push_back((seq, run));
        scan.walked += run;
    }
    Ok(scan)
}

/// What [`RingJournal::recover`] found.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RingRecovery {
    /// Records of which a copy was damaged. They are whole in all copies now.
    pub repaired: u64,
    /// The first record that was durable once and is in no copy any more. To go on
    /// without it, [`RingJournal::erase_behind`].
    pub lost: Option<u64>,
}

/// A fixed-ring lifecycle journal over a [`JournalDevice`]. Single-writer,
/// serialized by the caller's `Mutex<..>` (the same discipline the file journal
/// relies on).
pub struct RingJournal {
    device: Arc<dyn JournalDevice>,
    block_count: u64,
    /// Oldest live block (prune boundary); persisted as `journal_ring_head`.
    head: u64,
    /// Next free block (rediscovered on open, never persisted).
    tail: u64,
    /// Live blocks in `[head, tail)`.
    used: u64,
    /// Number and length in blocks of the records in there. What the disks say
    /// they are is not asked again: the head must not go astray.
    records: VecDeque<(u64, u64)>,
    next_seq: u64,
}

impl RingJournal {
    /// Open the ring for append. `ring_head` is the persisted prune boundary
    /// (`manifest.journal_ring_head`); `next_seq` is the caller's authoritative
    /// next seq (post-recovery), mirroring [`super::journal::LifecycleJournal::open`].
    /// The tail + live-block count are rediscovered by scanning from `ring_head`.
    /// `durable_seq` is what the manifest that names `ring_head` covers.
    pub fn open(
        device: Arc<dyn JournalDevice>,
        ring_head: u64,
        durable_seq: u64,
        next_seq: u64,
    ) -> Result<Self> {
        let block_count = device.block_count();
        if block_count == 0 {
            return Err(MetaDbError::InvalidArgument(
                "ring journal device has zero blocks".into(),
            ));
        }
        if ring_head >= block_count {
            return Err(MetaDbError::Corruption(format!(
                "ring journal head {ring_head} >= block_count {block_count}",
            )));
        }
        let mut ring = ReadAhead::new(device.as_ref(), block_count, ring_head);
        let mut scan = scan_from(&mut ring, durable_seq, |_, _, _| Ok(()))?;
        // An empty ring that has wrapped still holds the last lap, one valid record
        // after the other: all of it, or as far as it is whole. Counted as live they
        // would refuse every append until the next checkpoint, and what is appended
        // behind a gap in them is not found again. Records that are kept although
        // the manifest covers them reach up to `durable_seq` at least.
        let is_all = scan.walked == block_count && scan.max_seq <= durable_seq;
        if is_all || scan.max_seq < durable_seq {
            scan.walked = 0;
            scan.records.clear();
        }
        Ok(Self {
            device,
            block_count,
            head: ring_head,
            tail: (ring_head + scan.walked) % block_count,
            used: scan.walked,
            records: scan.records,
            next_seq: next_seq.max(scan.max_seq.saturating_add(1)),
        })
    }

    /// Make the copies of every record the same, and find out whether one is lost.
    /// Before [`Self::replay`] and [`Self::open`], with the same arguments.
    pub fn recover(
        device: &Arc<dyn JournalDevice>,
        ring_head: u64,
        durable_seq: u64,
    ) -> Result<RingRecovery> {
        let block_count = device.block_count();
        let mut found = RingRecovery::default();
        if block_count == 0 || ring_head >= block_count {
            return Ok(found);
        }
        let mut ring = ReadAhead::new(device.as_ref(), block_count, ring_head);
        let mut settled = false;
        // Whether the last record so far was in one copy only. That is normal if
        // it was being written when everything stopped, but not in front of others.
        let mut last_differed = false;
        let scan = scan_from(&mut ring, durable_seq, |ring, offset, record| {
            found.repaired += u64::from(last_differed);
            last_differed = !record.same;
            if last_differed {
                ring.settle(offset, &record)?;
                settled = true;
            }
            Ok(())
        })?;
        if settled {
            device.flush()?;
        }
        let missing = scan.max_seq.max(durable_seq) + 1;
        if Self::is_behind(&mut ring, scan.walked, missing) {
            found.lost = Some(missing);
        }
        Ok(found)
    }

    /// Whether there is a record behind the tail at `offset` that comes after
    /// number `missing`, which should be there.
    fn is_behind(ring: &mut ReadAhead<'_>, offset: u64, missing: u64) -> bool {
        const NEAR: u64 = 256;
        const FAR: u64 = (WAL_MAX_BODY / BLOCK_SIZE) as u64 + NEAR;
        if offset >= ring.block_count {
            return false;
        }
        // Behind an unwritten block or an old record there is hardly anything. If it
        // is neither, something was written there, which may have been long.
        let Ok((blocks, at)) = ring.blocks(offset, 1) else {
            return false;
        };
        let is_unwritten = blocks.of_block(at).all(|block| block.iter().all(|&byte| byte == 0));
        let is_incomplete = blocks.of_block(at).any(|block| parse_header(block).0 == missing);
        if is_incomplete {
            tracing::warn!(
                seq = missing,
                "metadb: the last record of the lifecycle journal is not complete: it was \
                 being written when the engine stopped, or it is damaged in all copies"
            );
        }
        let is_old = matches!(ring.record(offset, 1..=missing - 1), Ok(Some(_)));
        if !is_old && matches!(ring.record(offset, missing + 1..=u64::MAX), Ok(Some(_))) {
            return true;
        }
        let far = if is_unwritten || is_old { NEAR } else { FAR };
        for distance in 1..far.min(ring.block_count - offset) {
            let Ok((blocks, at)) = ring.blocks(offset + distance, 1) else {
                return false;
            };
            // Each one in between takes a block at least. The missing one itself is there
            // if the walk ended before it, at one that the manifest covers.
            let later: Vec<u64> = blocks
                .of_block(at)
                .map(|block| parse_header(block).0)
                .filter(|seq| (missing..=missing + distance).contains(seq))
                .collect();
            for seq in later {
                if let Ok(Some(_)) = ring.record(offset + distance, seq..=seq) {
                    return true;
                }
            }
        }
        false
    }

    /// Give up what is behind the tail, after [`Self::recover`] found it: else it
    /// would be replayed again once there is another record in place of the lost one.
    pub fn erase_behind(
        device: &Arc<dyn JournalDevice>,
        ring_head: u64,
        durable_seq: u64,
    ) -> Result<()> {
        let block_count = device.block_count();
        let mut ring = ReadAhead::new(device.as_ref(), block_count, ring_head);
        let scan = scan_from(&mut ring, durable_seq, |_, _, _| Ok(()))?;
        for offset in scan.walked..block_count {
            device.write_block((ring_head + offset) % block_count, &[0; BLOCK_SIZE])?;
        }
        device.flush()
    }

    /// Check the copies of all live records and repair what is damaged. Returns how
    /// many that were, and the records that no copy has whole.
    pub fn check(&self) -> Result<(u64, Vec<u64>)> {
        let mut ring = ReadAhead::new(self.device.as_ref(), self.block_count, self.head);
        let (mut repaired, mut bad, mut offset) = (0, Vec::new(), 0);
        for &(seq, run) in &self.records {
            match ring.record(offset, seq..=seq) {
                Ok(Some(record)) if record.same => {}
                Ok(Some(record)) => {
                    ring.settle(offset, &record)?;
                    repaired += 1;
                }
                // Or no disk can read it.
                Ok(None) | Err(MetaDbError::Io(_)) => bad.push(seq),
                Err(error) => return Err(error),
            }
            offset += run;
        }
        if repaired > 0 {
            self.device.flush()?;
        }
        Ok((repaired, bad))
    }

    /// Replay records with `seq > from_seq` from `ring_head`, in seq order.
    /// Mirrors [`super::journal::LifecycleJournal::replay`] (static, pre-open).
    pub fn replay<F>(
        device: &Arc<dyn JournalDevice>,
        ring_head: u64,
        from_seq: u64,
        mut apply: F,
    ) -> Result<u64>
    where
        F: FnMut(LifecycleRecord) -> Result<()>,
    {
        let block_count = device.block_count();
        if block_count == 0 || ring_head >= block_count {
            return Ok(from_seq);
        }
        let mut ring = ReadAhead::new(device.as_ref(), block_count, ring_head);
        let scan = scan_from(&mut ring, from_seq, |_, _, record| {
            if record.seq > from_seq {
                apply(LifecycleRecord {
                    seq: record.seq,
                    body: record.body().to_vec(),
                })?;
            }
            Ok(())
        })?;
        Ok(scan.max_seq.max(from_seq))
    }

    /// Every refusal [`Self::append`] makes before it writes.
    pub fn check_append(&self, body_len: usize) -> Result<()> {
        super::check_body_len(body_len)?;
        let run = run_blocks(body_len);
        if run > self.block_count {
            return Err(MetaDbError::InvalidArgument(format!(
                "lifecycle record needs {run} blocks but ring holds only {}",
                self.block_count
            )));
        }
        if run > self.block_count - self.used {
            return Err(MetaDbError::OutOfSpace); // ring full; a checkpoint prunes it.
        }
        Ok(())
    }

    /// Append `body`, flush, return the assigned seq. Fails with a clean
    /// [`MetaDbError::OutOfSpace`] when the record would overwrite live blocks
    /// (`JournalFull`) — the caller (range_delete / snapshot / etc.) propagates it.
    pub fn append(&mut self, body: &[u8]) -> Result<u64> {
        self.check_append(body.len())?;
        let run = run_blocks(body.len());
        let seq = self.next_seq;

        // Frame + zero-pad to a whole number of blocks, then write only free
        // blocks [tail, tail+run) (never a live block), and flush.
        let mut framed = Vec::with_capacity((run as usize) * BLOCK_SIZE);
        encode_frame(&mut framed, seq, body);
        let end = framed.len();
        let check = header_check(&framed, self.tail);
        framed.resize((run as usize) * BLOCK_SIZE, 0);
        if let Some(behind) = framed.get_mut(end..end + check.len()) {
            behind.copy_from_slice(&check);
        }
        for i in 0..run {
            let idx = (self.tail + i) % self.block_count;
            let start = (i as usize) * BLOCK_SIZE;
            self.device
                .write_block(idx, &framed[start..start + BLOCK_SIZE])?;
        }
        self.device.flush()?;

        self.next_seq = self
            .next_seq
            .checked_add(1)
            .ok_or(MetaDbError::OutOfSpace)?;
        self.tail = (self.tail + run) % self.block_count;
        self.used += run;
        self.records.push_back((seq, run));
        Ok(seq)
    }

    /// Non-mutating counterpart of [`prune`](Self::prune): the `ring_head` this
    /// journal *would* advance to if pruned at `checkpoint_seq`, without freeing
    /// any block.
    ///
    /// This is the load-bearing half of the crash-safe prune ordering. The
    /// checkpoint path must: (1) `prune_target` → stamp the result into
    /// `manifest.journal_ring_head`; (2) commit the manifest durably; (3) only
    /// **then** call [`prune`](Self::prune) to free the blocks in memory. If it
    /// freed blocks before the head was durable, a wrapped append could reuse a
    /// block below the *persisted* head and a crash would leave replay scanning
    /// from a head that no longer starts a valid record. Deferring the in-memory
    /// free until the target head is durable keeps the persisted head pointing at
    /// a block that is never reused out from under it.
    pub fn prune_target(&self, checkpoint_seq: u64) -> Result<u64> {
        Ok(self.covered(checkpoint_seq).0)
    }

    /// Advance the prune boundary past every record with `seq <= checkpoint_seq`,
    /// freeing their blocks for reuse. Returns the new `ring_head`. Rewrites
    /// nothing. Call ONLY after a manifest commit carrying
    /// [`prune_target`](Self::prune_target)'s head is durable (see that method).
    pub fn prune(&mut self, checkpoint_seq: u64) -> Result<u64> {
        let (target, freed, records) = self.covered(checkpoint_seq);
        self.head = target;
        self.used -= freed;
        self.records.drain(..records);
        Ok(self.head)
    }

    /// `(target_head, freed_blocks, records)` of the records at the head up to
    /// `checkpoint_seq`. Appends only touch the tail, so this is stable against
    /// concurrent appends and identical whether called before or after the
    /// intervening manifest commit.
    fn covered(&self, checkpoint_seq: u64) -> (u64, u64, usize) {
        let records = self.records.partition_point(|&(seq, _)| seq <= checkpoint_seq);
        let freed = self.records.range(..records).map(|&(_, run)| run).sum::<u64>();
        ((self.head + freed) % self.block_count, freed, records)
    }

    /// Next seq the ring will hand out.
    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Current prune boundary (persist as `manifest.journal_ring_head`).
    pub fn ring_head(&self) -> u64 {
        self.head
    }

    /// Live blocks currently held (diagnostics / tests).
    pub fn used_blocks(&self) -> u64 {
        self.used
    }
}

#[cfg(test)]
mod tests;
