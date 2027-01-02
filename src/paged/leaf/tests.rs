use proptest::prelude::*;

use super::*;
use crate::page::PAGE_PAYLOAD_SIZE;

fn unit(pba: u64, blocks: u8, stamp: u64) -> Mapping {
    Mapping {
        pba,
        seq: stamp,
        birth: stamp,
        compressed: u32::from(blocks) * 1500,
        crc: pba as u32 ^ 0xCAFE_BABE,
        blocks,
        compression: 1,
        mapped: true,
        ..Mapping::NONE
    }
}

fn raw(pba: u64, stamp: u64) -> Mapping {
    Mapping {
        compressed: BLOCK_SIZE,
        compression: 0,
        ..unit(pba, 1, stamp)
    }
}

/// Encoded size, after checking that every reader gives back `mappings`.
fn round_trip(mappings: &[Mapping]) -> Option<usize> {
    let mut payload = [0xA5; PAGE_PAYLOAD_SIZE];
    let size = Encoder::default().encode(mappings, &mut payload)?;
    assert!(payload[size..].iter().all(|&b| b == 0));
    check(&payload, mappings);
    Some(size)
}

fn check(payload: &[u8], mappings: &[Mapping]) {
    let leaf = Reader::new(payload, mappings.len()).unwrap();
    let mut all = vec![Mapping::NONE; mappings.len()];
    leaf.read_into(&mut all).unwrap();
    assert_eq!(all, mappings);
    for (lba, m) in mappings.iter().enumerate() {
        assert_eq!(leaf.get(lba).unwrap(), m.get(), "LBA {lba}");
    }
    let mut blocks: Vec<u64> = Vec::new();
    leaf.for_each_unit(|lba, m| {
        assert_eq!(leaf.get(lba).unwrap(), Some(m.value()));
        Ok(blocks.push(m.pba))
    })
    .unwrap();
    blocks.sort_unstable();
    blocks.dedup();
    let mut want: Vec<u64> = mappings.iter().filter(|m| m.mapped).map(|m| m.pba).collect();
    want.sort_unstable();
    want.dedup();
    assert_eq!(blocks, want);
}

#[test]
fn a_value_survives_and_what_does_not_fit_is_refused() {
    let m = Mapping {
        slot_offset: 4095,
        offset: 254,
        flags: 0xFF,
        ..unit(u64::MAX, 255, 7)
    };
    assert_eq!(Mapping::parse(&m.value()).unwrap(), m);
    let refused = |at: usize, bytes: &[u8]| {
        let mut value = m.value();
        value.0[at..at + bytes.len()].copy_from_slice(bytes);
        Mapping::parse(&value).unwrap_err();
    };
    refused(9, &(1u32 << 20).to_be_bytes());
    refused(13, &5000u32.to_be_bytes());
    refused(17, &254u16.to_be_bytes());
    refused(19, &256u16.to_be_bytes());
    refused(25, &4096u16.to_be_bytes());
    let mut large = m.value();
    large.0[13..17].copy_from_slice(&(256 * BLOCK_SIZE).to_be_bytes());
    large.0[17..19].copy_from_slice(&256u16.to_be_bytes());
    Mapping::parse(&large).unwrap_err();

    // A zero mapping: 1 LBA, but no unit.
    let mut zero = L2pValue::ZERO;
    zero.0[17..19].copy_from_slice(&1u16.to_be_bytes());
    zero.0[27] = 2;
    let back = Mapping::parse(&zero).unwrap().value();
    zero.0[17..19].fill(0);
    assert_eq!(back, zero);
}

#[test]
fn a_leaf_of_128_lbas_holds_the_worst_there_is() {
    // Nothing shared: a stamp each, slot offsets, PBAs far apart.
    let worst = |i: usize| Mapping {
        slot_offset: 1 + i as u16,
        offset: (i % 7) as u8,
        birth: 1 + i as u64 * 3_000_000_000,
        seq: 5 + i as u64 * 11,
        ..unit((i as u64).wrapping_mul(0x9E37_79B9) % (1 << 40), 32, 0)
    };
    let mappings: Vec<Mapping> = (0..128).map(worst).collect();
    assert_eq!(round_trip(&mappings), Some(32 + 128 * 30));
    let twice: Vec<Mapping> = (0..256).map(worst).collect();
    assert_eq!(round_trip(&twice), None);
}

#[test]
fn what_lbas_have_in_common_is_stored_once() {
    // 512 blocks written uncompressed in one go: 4 bytes per LBA and one run.
    let one: Vec<Mapping> = (0..512).map(|i| raw(1000 + i, 5)).collect();
    assert_eq!(round_trip(&one), Some(32 + 3 + 9 + 7 + 512 * 4));
    // 128 KiB units.
    let units: Vec<Mapping> = (0..512u64)
        .map(|i| Mapping {
            offset: (i % 32) as u8,
            ..unit(1000 + i / 32 * 12, 32, 5)
        })
        .collect();
    assert_eq!(round_trip(&units), Some(32 + 9 + 16 * (3 + 16)));
    // One mapping for all, such as zeros.
    let same = vec![unit(0, 0, 9); 512];
    assert_eq!(round_trip(&same), Some(32 + 3 + 9 + 18));
    assert_eq!(round_trip(&[Mapping::NONE; 256]), Some(32 + 3));
}

#[test]
fn runs_end_where_something_differs() {
    let base = raw(100, 5);
    let next = |change: fn(&mut Mapping)| {
        let mut m = raw(101, 5);
        change(&mut m);
        let mut mappings = vec![Mapping::NONE; 128];
        (mappings[3], mappings[4]) = (base, m);
        round_trip(&mappings).unwrap()
    };
    let together = next(|_| ());
    assert_eq!(together, 32 + 3 * 3 + 9 + 7 + 2 * 4);
    for change in [
        (|m| m.pba += 1) as fn(&mut Mapping),
        |m| m.flags = 1,
        |m| m.seq = 6,
        |m| m.birth = 6,
        |m| m.slot_offset = 512,
        |m| m.compression = 1,
        |m| m.compressed = 4000,
        |m| (m.blocks, m.offset) = (2, 1),
    ] {
        assert!(next(change) > together);
    }
}

/// nvme-box 2026-10-15: a leaf whose oldest LBA kept sequence number 169,713
/// took a write at 4,295,437,727, and the span no longer fit 32 bits.
#[test]
fn a_seq_span_past_u32_raises_the_oldest() {
    let mut mappings = vec![Mapping::NONE; 128];
    let newest = 169_713 + u64::from(u32::MAX) + 1000;
    for (lba, seq) in [(0, 169_713), (1, 2000 + 169_713), (2, newest), (3, 0)] {
        mappings[lba] = Mapping {
            seq,
            ..raw(50 + 2 * lba as u64, 1)
        };
    }
    let mut payload = [0; PAGE_PAYLOAD_SIZE];
    Encoder::default().encode(&mappings, &mut payload).unwrap();
    mappings[0].seq = newest - MAX_SEQ_DELTA;
    check(&payload, &mappings);
    assert_eq!(round_trip(&mappings).is_some(), true, "stable from then on");
}

#[test]
fn spans_past_40_bits_are_refused_not_wrapped() {
    let mut mappings = vec![Mapping::NONE; 128];
    mappings[0] = raw(5, 1);
    mappings[9] = raw(5 + U40_MAX - 1, 1);
    assert!(round_trip(&mappings).is_some());
    mappings[9].pba += 1;
    assert_eq!(round_trip(&mappings), None);
    mappings[9] = Mapping {
        birth: U40_MAX,
        ..raw(6, 1)
    };
    assert!(round_trip(&mappings).is_some());
    mappings[9].birth += 1;
    assert_eq!(round_trip(&mappings), None);
}

#[test]
fn nonsense_is_an_error() {
    let mappings: Vec<Mapping> = (0..256)
        .map(|i| match i % 9 {
            0 => Mapping::NONE,
            1..5 => raw(i * 3, i % 4),
            _ => Mapping {
                offset: (i % 9) as u8,
                ..unit(i / 9, 8, 3)
            },
        })
        .collect();
    let mut good = [0; PAGE_PAYLOAD_SIZE];
    let size = Encoder::default().encode(&mappings, &mut good).unwrap();
    // Any byte may be anything: no reader may panic.
    for at in 0..size {
        for value in [0, 1, 0x7F, 0x80, 0xFF, good[at] ^ 1] {
            let mut bad = good;
            bad[at] = value;
            for lbas in [128, 256, 512] {
                let Ok(leaf) = Reader::new(&bad, lbas) else {
                    continue;
                };
                let _ = leaf.for_each(|_, _| Ok(()));
                let _ = leaf.for_each_unit(|_, _| Ok(()));
                for lba in (0..lbas).step_by(5) {
                    let _ = leaf.get(lba);
                }
            }
        }
    }
    assert!(Reader::new(&[0; PAGE_PAYLOAD_SIZE], 128).is_err());
}

/// Runs as they come from writes: raw extents, units and pieces of them,
/// repeats, holes, single LBAs.
fn any_leaf() -> impl Strategy<Value = Vec<Mapping>> {
    let piece = (0..6u8, 1..60usize, 0..1u64 << 30, 0..6u64, any::<u32>(), 0..4u8);
    let pieces = prop::collection::vec(piece, 1..200);
    (pieces, prop::sample::select(vec![128usize, 256, 512])).prop_map(|(pieces, lbas)| {
        let mut out = Vec::new();
        for (kind, len, pba, stamp, crc, flags) in pieces {
            let stamp = stamp * 1_000_003;
            for i in 0..len {
                let m = match kind {
                    0 => Mapping::NONE,
                    1 => raw(pba + i as u64, stamp),
                    2 => raw(pba * (i as u64 + 1), stamp + i as u64),
                    3 => Mapping {
                        offset: (crc as u8 / 2) + i as u8,
                        ..unit(pba, 200, stamp)
                    },
                    4 => Mapping {
                        slot_offset: (crc % 4096) as u16,
                        compressed: crc >> 12,
                        offset: i as u8,
                        ..unit(pba, 60, stamp)
                    },
                    _ => unit(pba, 3, stamp),
                };
                out.push(if m.mapped {
                    Mapping {
                        crc: if kind < 3 { crc ^ i as u32 } else { crc },
                        flags,
                        ..m
                    }
                } else {
                    m
                });
            }
        }
        out.resize(lbas, Mapping::NONE);
        out
    })
}

proptest! {
    #[test]
    fn leaves_round_trip(mappings in any_leaf()) {
        let size = round_trip(&mappings);
        if mappings.len() == 128 {
            prop_assert!(size.is_some());
        }
        if let Some(size) = size {
            // Room is what counts, not what is written into it.
            let mut exact = vec![0; size];
            prop_assert_eq!(Encoder::default().encode(&mappings, &mut exact), Some(size));
            prop_assert_eq!(Encoder::default().encode(&mappings, &mut exact[..size - 1]), None);
        }
    }
}
