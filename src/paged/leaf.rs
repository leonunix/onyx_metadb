//! How an L2P leaf stores its mappings.
//!
//! A leaf covers 128, 256 or 512 consecutive LBAs, as many as fit its page (see
//! [`crate::paged::tree`] for how one is split and joined). Neighbouring LBAs
//! mostly belong together: they lie in one compression unit, or they are
//! uncompressed blocks that were written, and allocated, in one go. The leaf
//! therefore stores **runs**: what the LBAs of a run have in common once, and
//! per LBA nothing, or the checksum where each block has its own.
//!
//! ```text
//!   [ 0.. 2]  number of runs       u16
//!   [ 2.. 3]  number of stamps     u8
//!   [ 3.. 4]  VERSION              u8
//!   [ 4.. 8]  zero
//!   [ 8..16]  base_pba             u64   lowest PBA of the leaf
//!   [16..24]  base_birth           u64   lowest birth LSN (0: none has one)
//!   [24..32]  base_seq             u64   see `saturating_seq_base`
//!   then      runs                 3 B each: first LBA (9 bits), kind (3), offset
//!                                  of its body in the payload (12); ascending
//!   then      stamps               9 B each: birth LSN - base_birth (u40),
//!                                  sequence number - base_seq (u32);
//!                                  all ones = 0, "none"
//!   then      bodies, by kind
//!     HOLE    nothing: the LBAs are not mapped
//!     RAW     PBA - base_pba (u40) of the first LBA, stamp (u8), flags (u8),
//!             a CRC (u32) per LBA. Each LBA is an uncompressed unit of its own,
//!             in consecutive blocks.
//!     UNIT    PBA - base_pba (u40), stamp (u8), flags (u8), compression (u8),
//!             compressed size (u16), blocks (u8), offset in the unit of the
//!             first LBA (u8), CRC (u32). The offset ascends with the LBA.
//!     LONG    PBA - base_pba (u40), stamp (u8), flags (u8), compression (u8),
//!             compressed size (20 bits), blocks (8), offset in the unit (8),
//!             slot offset (12), CRC (u32). The offset ascends with the LBA.
//!     SAME    as LONG; every LBA of the run has exactly this value.
//! ```
//!
//! A run ends where the next begins; the last one at the end of the leaf.
//! Integers are big-endian.
//!
//! The longest a mapping of its own can be is a LONG run with a stamp nobody
//! shares, 30 bytes, and 128 of those fit: a leaf of 128 LBAs always has room.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{MetaDbError, Result};
use crate::paged::format::{L2pValue, LEAF_VALUE_SIZE};

/// Recorded in the manifest too: a database written with another leaf format is
/// refused at open.
///
/// 1..=6: a slot array and a dictionary of units, 128 LBAs to a page.
/// 7: runs, 128 to 512 LBAs to a page; tree keys are shard-local ([`crate::shard_keys`]).
pub const VERSION: u8 = 7;

/// LBAs of the smallest leaf, and of one slot of the index page above it.
pub(crate) const MIN_LBAS: usize = 128;
/// LBAs of the largest leaf.
pub(crate) const MAX_LBAS: usize = 512;

const BLOCK_SIZE: u32 = 4096;
const HEADER: usize = 32;
const RUN: usize = 3;
const STAMP: usize = 9;
const RAW_FIXED: usize = 7;
const UNIT_BODY: usize = 16;
const LONG_BODY: usize = 18;

const _: () = {
    use crate::page::PAGE_PAYLOAD_SIZE;
    assert!(HEADER + MIN_LBAS * (RUN + STAMP + LONG_BODY) <= PAGE_PAYLOAD_SIZE);
    assert!(PAGE_PAYLOAD_SIZE <= 1 << 12);
    assert!(MAX_LBAS <= 1 << 9);
};

const HOLE: u8 = 0;
const RAW: u8 = 1;
const UNIT: u8 = 2;
const LONG: u8 = 3;
const SAME: u8 = 4;

const U40_MAX: u64 = (1 << 40) - 1;
const MAX_SEQ_DELTA: u64 = u32::MAX as u64 - 1;

/// Sequence numbers raised to a base, process-wide.
static SEQ_CLAMPS: AtomicU64 = AtomicU64::new(0);

pub fn seq_clamps() -> u64 {
    SEQ_CLAMPS.load(Ordering::Relaxed)
}

/// The base for live sequence numbers spanning `min..=max`.
///
/// A leaf keeps the number of its oldest LBA for as long as nobody rewrites it,
/// so sooner or later the span is more than 32 bits. The base then stays within
/// reach of `max`, and older numbers are stored as the base itself. They are
/// only read by `seq_guard_rejects` ("is this remap older than what is there?"),
/// and a number 4 G behind the newest is still older than everything in flight.
/// The DedupScanner replays numbers it has read; if one was raised meanwhile, its
/// remap counts as a lost race and is tried again.
fn saturating_seq_base(min: u64, max: u64) -> u64 {
    min.max(max.saturating_sub(MAX_SEQ_DELTA))
}

/// An [`L2pValue`], taken apart. `mapped == false`: no value, the rest is zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Mapping {
    pba: u64,
    seq: u64,
    birth: u64,
    compressed: u32,
    crc: u32,
    slot_offset: u16,
    blocks: u8,
    offset: u8,
    compression: u8,
    flags: u8,
    pub(crate) mapped: bool,
}

impl Mapping {
    pub(crate) const NONE: Self = Self {
        pba: 0,
        seq: 0,
        birth: 0,
        compressed: 0,
        crc: 0,
        slot_offset: 0,
        blocks: 0,
        offset: 0,
        compression: 0,
        flags: 0,
        mapped: false,
    };

    /// Refuses what a leaf has no room for: units of more than 255 blocks, a
    /// size that is not whole blocks, a slot offset past its block.
    ///
    /// The unit's number of LBAs is its size and is not kept twice. Only a zero
    /// mapping, which has no unit, says 1 LBA and size 0; it comes back as 0.
    pub(crate) fn parse(value: &L2pValue) -> Result<Self> {
        let v = &value.0;
        let u16_at = |at: usize| u16::from_be_bytes([v[at], v[at + 1]]);
        let u32_at = |at: usize| u32::from_be_bytes(v[at..at + 4].try_into().unwrap());
        let u64_at = |at: usize| u64::from_be_bytes(v[at..at + 8].try_into().unwrap());
        let original = u32_at(13);
        let compressed = u32_at(9);
        let blocks = u8::try_from(original / BLOCK_SIZE).ok();
        let offset = u8::try_from(u16_at(19)).ok();
        let slot_offset = u16_at(25);
        let lba_count = u32::from(u16_at(17));
        let (Some(blocks), Some(offset), true, true, true) = (
            blocks,
            offset,
            original == lba_count * BLOCK_SIZE || original == 0,
            compressed < 1 << 20,
            slot_offset < 1 << 12,
        ) else {
            return Err(MetaDbError::InvalidArgument(format!(
                "L2P value out of range: PBA {}, {compressed} bytes compressed, {original} \
                 original, {lba_count} LBAs, offset {} in the unit, slot offset {slot_offset}",
                u64_at(0),
                u16_at(19),
            )));
        };
        Ok(Self {
            pba: u64_at(0),
            seq: u64_at(28),
            birth: u64_at(36),
            compressed,
            crc: u32_at(21),
            slot_offset,
            blocks,
            offset,
            compression: v[8],
            flags: v[27],
            mapped: true,
        })
    }

    pub(crate) fn value(&self) -> L2pValue {
        let mut v = [0u8; LEAF_VALUE_SIZE];
        v[0..8].copy_from_slice(&self.pba.to_be_bytes());
        v[8] = self.compression;
        v[9..13].copy_from_slice(&self.compressed.to_be_bytes());
        v[13..17].copy_from_slice(&(u32::from(self.blocks) * BLOCK_SIZE).to_be_bytes());
        v[17..19].copy_from_slice(&u16::from(self.blocks).to_be_bytes());
        v[19..21].copy_from_slice(&u16::from(self.offset).to_be_bytes());
        v[21..25].copy_from_slice(&self.crc.to_be_bytes());
        v[25..27].copy_from_slice(&self.slot_offset.to_be_bytes());
        v[27] = self.flags;
        v[28..36].copy_from_slice(&self.seq.to_be_bytes());
        v[36..44].copy_from_slice(&self.birth.to_be_bytes());
        L2pValue(v)
    }

    pub(crate) fn get(&self) -> Option<L2pValue> {
        self.mapped.then(|| self.value())
    }

    fn is_raw_block(&self) -> bool {
        self.compression == 0
            && self.compressed == BLOCK_SIZE
            && self.blocks == 1
            && self.offset == 0
            && self.slot_offset == 0
    }

    /// `next` continues a RAW run of which `self` is the last LBA.
    fn raw_goes_on(&self, next: &Self) -> bool {
        next.mapped
            && next.is_raw_block()
            && self.pba.checked_add(1) == Some(next.pba)
            && (self.seq, self.birth, self.flags) == (next.seq, next.birth, next.flags)
    }

    /// `next` is the following block of the same unit.
    fn unit_goes_on(&self, next: &Self) -> bool {
        self.offset.checked_add(1) == Some(next.offset)
            && *next == Self { offset: next.offset, ..*self }
    }
}

struct Run {
    first: u16,
    kind: u8,
    stamp: u8,
}

/// Turns mappings into a leaf. Keeps its buffers from call to call.
#[derive(Default)]
pub(crate) struct Encoder {
    runs: Vec<Run>,
    stamps: Vec<(u64, u64)>,
}

/// Looked at for a stamp that is there already; the newest come first.
const RECENT_STAMPS: usize = 8;

impl Encoder {
    /// Write `mappings` (128, 256 or 512) to `payload` and return the number of
    /// bytes, everything behind them being zero. `None` if there is no room, or
    /// if the PBAs or birth LSNs are more than 40 bits apart; for 128 mappings
    /// only the latter can be.
    pub(crate) fn encode(&mut self, mappings: &[Mapping], payload: &mut [u8]) -> Option<usize> {
        debug_assert!([128, 256, 512].contains(&mappings.len()));
        let bases = Bases::of(mappings)?;
        let bodies = self.find_runs(mappings, payload.len())?;
        let stamps_at = HEADER + self.runs.len() * RUN;
        let mut at = stamps_at + self.stamps.len() * STAMP;
        let end = at + bodies;
        if end > payload.len() {
            return None;
        }

        payload.fill(0);
        payload[0..2].copy_from_slice(&(self.runs.len() as u16).to_be_bytes());
        payload[2] = self.stamps.len() as u8;
        payload[3] = VERSION;
        payload[8..16].copy_from_slice(&bases.pba.to_be_bytes());
        payload[16..24].copy_from_slice(&bases.birth.to_be_bytes());
        payload[24..32].copy_from_slice(&bases.seq.to_be_bytes());
        for (i, &(birth, seq)) in self.stamps.iter().enumerate() {
            let out = &mut payload[stamps_at + i * STAMP..][..STAMP];
            put_u40(out, if birth == 0 { U40_MAX } else { birth - bases.birth });
            let delta = match seq {
                0 => u32::MAX,
                _ if seq < bases.seq => {
                    SEQ_CLAMPS.fetch_add(1, Ordering::Relaxed);
                    0
                }
                _ => (seq - bases.seq) as u32,
            };
            out[5..9].copy_from_slice(&delta.to_be_bytes());
        }
        for (i, run) in self.runs.iter().enumerate() {
            let next = self.runs.get(i + 1).map_or(mappings.len(), |next| next.first as usize);
            let lbas = &mappings[run.first as usize..next];
            let body_at = if run.kind == HOLE { 0 } else { at };
            let packed = (run.first as u32) << 15 | (run.kind as u32) << 12 | body_at as u32;
            payload[HEADER + i * RUN..][..RUN].copy_from_slice(&packed.to_be_bytes()[1..]);
            if run.kind == HOLE {
                continue;
            }
            let m = &lbas[0];
            let body = &mut payload[at..];
            put_u40(body, m.pba - bases.pba);
            body[5] = run.stamp;
            body[6] = m.flags;
            match run.kind {
                RAW => {
                    for (out, m) in body[RAW_FIXED..].chunks_exact_mut(4).zip(lbas) {
                        out.copy_from_slice(&m.crc.to_be_bytes());
                    }
                }
                UNIT => {
                    body[7] = m.compression;
                    body[8..10].copy_from_slice(&(m.compressed as u16).to_be_bytes());
                    body[10] = m.blocks;
                    body[11] = m.offset;
                    body[12..16].copy_from_slice(&m.crc.to_be_bytes());
                }
                _ => {
                    body[7] = m.compression;
                    let sizes = u64::from(m.compressed) << 28
                        | u64::from(m.blocks) << 20
                        | u64::from(m.offset) << 12
                        | u64::from(m.slot_offset);
                    body[8..14].copy_from_slice(&sizes.to_be_bytes()[2..]);
                    body[14..18].copy_from_slice(&m.crc.to_be_bytes());
                }
            }
            at += body_len(run.kind, lbas.len());
        }
        debug_assert_eq!(at, end);
        Some(end)
    }

    /// Fill `runs` and `stamps`; returns the size of the bodies. `None` as soon
    /// as it is certain that they do not fit.
    fn find_runs(&mut self, mappings: &[Mapping], room: usize) -> Option<usize> {
        self.runs.clear();
        self.stamps.clear();
        let mut bodies = 0;
        let mut first = 0;
        while first < mappings.len() {
            let rest = &mappings[first..];
            let m = &rest[0];
            let goes_on = |yes: fn(&Mapping, &Mapping) -> bool| {
                1 + rest.windows(2).take_while(|pair| yes(&pair[0], &pair[1])).count()
            };
            let (kind, len) = if !m.mapped {
                (HOLE, goes_on(|_, next| !next.mapped))
            } else if rest.get(1) == Some(m) {
                (SAME, goes_on(|m, next| m == next))
            } else if m.is_raw_block() {
                (RAW, goes_on(Mapping::raw_goes_on))
            } else if m.slot_offset == 0 && m.compressed <= u32::from(u16::MAX) {
                (UNIT, goes_on(Mapping::unit_goes_on))
            } else {
                (LONG, goes_on(Mapping::unit_goes_on))
            };
            let stamp = if kind == HOLE { 0 } else { self.stamp((m.birth, m.seq))? };
            self.runs.push(Run {
                first: first as u16,
                kind,
                stamp,
            });
            bodies += body_len(kind, len);
            if HEADER + self.runs.len() * RUN + self.stamps.len() * STAMP + bodies > room {
                return None;
            }
            first += len;
        }
        Some(bodies)
    }

    fn stamp(&mut self, stamp: (u64, u64)) -> Option<u8> {
        let recent = self.stamps.len().saturating_sub(RECENT_STAMPS);
        if let Some(i) = self.stamps[recent..].iter().rposition(|s| *s == stamp) {
            return Some((recent + i) as u8);
        }
        if self.stamps.len() == u8::MAX as usize {
            return None;
        }
        self.stamps.push(stamp);
        Some((self.stamps.len() - 1) as u8)
    }
}

struct Bases {
    pba: u64,
    birth: u64,
    seq: u64,
}

impl Bases {
    fn of(mappings: &[Mapping]) -> Option<Self> {
        let (mut pba, mut birth, mut seq) = ((u64::MAX, 0), (u64::MAX, 0), (u64::MAX, 0));
        let widen = |span: &mut (u64, u64), v: u64| *span = (span.0.min(v), span.1.max(v));
        for m in mappings.iter().filter(|m| m.mapped) {
            widen(&mut pba, m.pba);
            if m.birth != 0 {
                widen(&mut birth, m.birth);
            }
            if m.seq != 0 {
                widen(&mut seq, m.seq);
            }
        }
        let base = |(min, max): (u64, u64)| if min > max { 0 } else { min };
        let fits = |(min, max): (u64, u64)| min > max || max - min < U40_MAX;
        (fits(pba) && fits(birth)).then(|| Self {
            pba: base(pba),
            birth: base(birth),
            seq: saturating_seq_base(base(seq), seq.1),
        })
    }
}

fn body_len(kind: u8, lbas: usize) -> usize {
    match kind {
        HOLE => 0,
        RAW => RAW_FIXED + 4 * lbas,
        UNIT => UNIT_BODY,
        _ => LONG_BODY,
    }
}

fn put_u40(out: &mut [u8], v: u64) {
    debug_assert!(v <= U40_MAX);
    out[..5].copy_from_slice(&v.to_be_bytes()[3..]);
}

fn get_u40(b: &[u8]) -> u64 {
    u64::from(u32::from_be_bytes([b[0], b[1], b[2], b[3]])) << 8 | u64::from(b[4])
}

/// A leaf to read from. Everything is checked: a page with a valid checksum and
/// nonsense in it is an error, not a panic.
pub(crate) struct Reader<'a> {
    payload: &'a [u8],
    lbas: usize,
    runs: usize,
}

/// A run read back: the mapping of its first LBA, and where the checksums of a
/// RAW run are.
struct Found<'a> {
    first: usize,
    end: usize,
    kind: u8,
    mapping: Mapping,
    crcs: &'a [u8],
}

impl Found<'_> {
    fn at(&self, lba: usize) -> Mapping {
        let i = lba - self.first;
        let mut m = self.mapping;
        match self.kind {
            RAW => {
                m.pba = m.pba.wrapping_add(i as u64);
                m.crc = u32::from_be_bytes(self.crcs[4 * i..4 * i + 4].try_into().unwrap());
            }
            UNIT | LONG => m.offset = m.offset.wrapping_add(i as u8),
            _ => {}
        }
        m
    }
}

impl<'a> Reader<'a> {
    pub(crate) fn new(payload: &'a [u8], lbas: usize) -> Result<Self> {
        let runs = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        let head = HEADER + runs * RUN + payload[2] as usize * STAMP;
        if payload[3] != VERSION || runs == 0 || runs > lbas || head > payload.len() {
            return Err(corrupt(format_args!(
                "version {}, {runs} runs, {} stamps, {lbas} LBAs",
                payload[3], payload[2]
            )));
        }
        Ok(Self { payload, lbas, runs })
    }

    /// `(first LBA, kind, offset of the body)`.
    fn run(&self, i: usize) -> (usize, u8, usize) {
        let b = &self.payload[HEADER + i * RUN..][..RUN];
        let packed = u32::from_be_bytes([0, b[0], b[1], b[2]]);
        ((packed >> 15) as usize, (packed >> 12 & 7) as u8, (packed & 0xFFF) as usize)
    }

    fn read_run(&self, i: usize) -> Result<Found<'a>> {
        let (first, kind, at) = self.run(i);
        let end = if i + 1 < self.runs { self.run(i + 1).0 } else { self.lbas };
        if kind > SAME || first >= end || end > self.lbas {
            return Err(corrupt(format_args!("run {i} of kind {kind} is LBAs {first}..{end}")));
        }
        let mut found = Found {
            first,
            end,
            kind,
            mapping: Mapping::NONE,
            crcs: &[],
        };
        if kind == HOLE {
            return Ok(found);
        }
        let stamps_at = HEADER + self.runs * RUN;
        let body = self.payload.get(at..at + body_len(kind, end - first));
        let stamp = body.map(|body| body[5]).filter(|&stamp| stamp < self.payload[2]);
        let (Some(body), Some(stamp)) = (body, stamp) else {
            return Err(corrupt(format_args!("run {i} of kind {kind} has no body at {at}")));
        };
        let base = |at: usize| u64::from_be_bytes(self.payload[at..at + 8].try_into().unwrap());
        let stamp = &self.payload[stamps_at + stamp as usize * STAMP..][..STAMP];
        let m = &mut found.mapping;
        m.mapped = true;
        m.pba = base(8).wrapping_add(get_u40(body));
        m.birth = match get_u40(stamp) {
            U40_MAX => 0,
            delta => base(16).wrapping_add(delta),
        };
        m.seq = match u32::from_be_bytes(stamp[5..9].try_into().unwrap()) {
            u32::MAX => 0,
            delta => base(24).wrapping_add(u64::from(delta)),
        };
        m.flags = body[6];
        match kind {
            RAW => {
                m.compressed = BLOCK_SIZE;
                m.blocks = 1;
                found.crcs = &body[RAW_FIXED..];
            }
            UNIT => {
                m.compression = body[7];
                m.compressed = u32::from(u16::from_be_bytes([body[8], body[9]]));
                m.blocks = body[10];
                m.offset = body[11];
                m.crc = u32::from_be_bytes(body[12..16].try_into().unwrap());
            }
            _ => {
                m.compression = body[7];
                let sizes = u64::from_be_bytes(body[6..14].try_into().unwrap());
                m.compressed = (sizes >> 28 & 0xF_FFFF) as u32;
                m.blocks = (sizes >> 20) as u8;
                m.offset = (sizes >> 12) as u8;
                m.slot_offset = (sizes & 0xFFF) as u16;
                m.crc = u32::from_be_bytes(body[14..18].try_into().unwrap());
            }
        }
        Ok(found)
    }

    /// The mapping of the leaf's LBA number `lba`.
    pub(crate) fn get(&self, lba: usize) -> Result<Option<L2pValue>> {
        debug_assert!(lba < self.lbas);
        let (mut low, mut high) = (0, self.runs);
        while high - low > 1 {
            let mid = (low + high) / 2;
            if self.run(mid).0 <= lba { low = mid } else { high = mid }
        }
        let run = self.read_run(low)?;
        if !(run.first..run.end).contains(&lba) {
            return Err(corrupt(format_args!("no run has LBA {lba}")));
        }
        Ok(run.at(lba).get())
    }

    fn for_each_run(&self, mut f: impl FnMut(&Found) -> Result<()>) -> Result<()> {
        let mut covered = 0;
        for i in 0..self.runs {
            let run = self.read_run(i)?;
            if run.first != covered {
                return Err(corrupt(format_args!("no run has LBA {covered}")));
            }
            covered = run.end;
            f(&run)?;
        }
        Ok(())
    }

    /// Every mapped LBA, ascending.
    pub(crate) fn for_each(&self, mut f: impl FnMut(usize, &Mapping) -> Result<()>) -> Result<()> {
        self.for_each_run(|run| {
            if run.kind == HOLE {
                return Ok(());
            }
            (run.first..run.end).try_for_each(|lba| f(lba, &run.at(lba)))
        })
    }

    /// At least one mapping of every unit, for a walk that asks which blocks are
    /// in use and not which LBAs map to them.
    pub(crate) fn for_each_unit(&self, mut f: impl FnMut(usize, &Mapping) -> Result<()>) -> Result<()> {
        self.for_each_run(|run| match run.kind {
            HOLE => Ok(()),
            RAW => (run.first..run.end).try_for_each(|lba| f(lba, &run.at(lba))),
            _ => f(run.first, &run.mapping),
        })
    }

    /// Every LBA of the leaf into `out`.
    pub(crate) fn read_into(&self, out: &mut [Mapping]) -> Result<()> {
        debug_assert_eq!(out.len(), self.lbas);
        out.fill(Mapping::NONE);
        self.for_each(|lba, m| {
            out[lba] = *m;
            Ok(())
        })
    }
}

fn corrupt(what: std::fmt::Arguments) -> MetaDbError {
    MetaDbError::Corruption(format!("L2P leaf: {what}"))
}

#[cfg(test)]
mod tests;
