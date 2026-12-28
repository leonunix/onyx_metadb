use super::*;
use crate::lifecycle_log::LifecycleOp;

fn dev(blocks: u64) -> Arc<dyn JournalDevice> {
    Arc::new(MemJournalDevice::new(blocks))
}

fn collect(device: &Arc<dyn JournalDevice>, head: u64, from_seq: u64) -> Vec<(u64, Vec<u8>)> {
    let mut out = Vec::new();
    RingJournal::replay(device, head, from_seq, |rec| {
        out.push((rec.seq, rec.body));
        Ok(())
    })
    .unwrap();
    out
}

#[test]
fn append_then_replay_round_trip() {
    let device = dev(16);
    let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
    assert_eq!(j.append(b"alpha").unwrap(), 1);
    assert_eq!(j.append(b"beta").unwrap(), 2);
    assert_eq!(j.append(b"gamma").unwrap(), 3);

    let got = collect(&device, 0, 0);
    assert_eq!(
        got,
        vec![
            (1, b"alpha".to_vec()),
            (2, b"beta".to_vec()),
            (3, b"gamma".to_vec()),
        ]
    );
}

#[test]
fn replay_skips_records_at_or_below_from_seq() {
    let device = dev(16);
    let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
    for i in 0..5 {
        j.append(format!("rec{i}").as_bytes()).unwrap();
    }
    // from_seq = 3 → only seqs 4,5 replay.
    let got = collect(&device, 0, 3);
    assert_eq!(got, vec![(4, b"rec3".to_vec()), (5, b"rec4".to_vec())]);
}

#[test]
fn empty_ring_replays_nothing() {
    let device = dev(8);
    assert!(collect(&device, 0, 0).is_empty());
    // Open on a pristine ring: next_seq honoured, no phantom records.
    let j = RingJournal::open(device, 0, 0, 1).unwrap();
    assert_eq!(j.next_seq(), 1);
    assert_eq!(j.used_blocks(), 0);
}

#[test]
fn large_body_spans_multiple_blocks() {
    let device = dev(64);
    let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
    // ~10 KiB body → 3 blocks (16B header + 10240B = 10256B → 3 blocks).
    let big = vec![0xABu8; 10 * 1024];
    j.append(b"small").unwrap();
    let seq = j.append(&big).unwrap();
    j.append(b"after").unwrap();
    assert_eq!(seq, 2);
    assert!(j.used_blocks() >= 5); // 1 + 3 + 1

    let got = collect(&device, 0, 0);
    assert_eq!(got.len(), 3);
    assert_eq!(got[1].0, 2);
    assert_eq!(got[1].1, big);
    assert_eq!(got[2], (3, b"after".to_vec()));
}

#[test]
fn reopen_rediscovers_tail_and_continues() {
    let device = dev(16);
    {
        let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
        j.append(b"one").unwrap();
        j.append(b"two").unwrap();
    }
    // Reopen: next_seq passed by caller must land after the scanned max.
    let mut j = RingJournal::open(device.clone(), 0, 0, 3).unwrap();
    assert_eq!(j.next_seq(), 3);
    assert_eq!(j.used_blocks(), 2);
    assert_eq!(j.append(b"three").unwrap(), 3);
    let got = collect(&device, 0, 0);
    assert_eq!(got.len(), 3);
    assert_eq!(got[2], (3, b"three".to_vec()));
}

#[test]
fn open_recovers_next_seq_when_hint_is_stale() {
    // If the caller's next_seq hint is below what's physically on the ring
    // (should not happen, but be defensive), open bumps to scanned_max + 1.
    let device = dev(16);
    {
        let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
        for _ in 0..4 {
            j.append(b"x").unwrap();
        }
    }
    let j = RingJournal::open(device, 0, 0, 1).unwrap();
    assert_eq!(j.next_seq(), 5);
}

#[test]
fn torn_tail_stops_replay_cleanly() {
    let device = dev(16);
    {
        let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
        j.append(b"good1").unwrap();
        j.append(b"good2").unwrap();
    }
    // Corrupt the third block (would-be next record's header block) with
    // garbage that is neither zero nor a valid contiguous frame.
    let mut garbage = vec![0u8; BLOCK_SIZE];
    garbage[0..8].copy_from_slice(&99u64.to_le_bytes()); // seq 99, discontiguous
    garbage[8..12].copy_from_slice(&4u32.to_le_bytes());
    garbage[12..16].copy_from_slice(&0xdead_beefu32.to_le_bytes());
    device.write_block(2, &garbage).unwrap();

    // Replay stops at the discontiguity: only the two good records survive.
    let got = collect(&device, 0, 0);
    assert_eq!(got, vec![(1, b"good1".to_vec()), (2, b"good2".to_vec())]);
    // Open rediscovers the tail right after the two good records.
    let j = RingJournal::open(device, 0, 0, 3).unwrap();
    assert_eq!(j.used_blocks(), 2);
    assert_eq!(j.next_seq(), 3);
}

#[test]
fn ring_full_returns_out_of_space() {
    // 4 blocks, each record 1 block; 4 fit, 5th overflows.
    let device = dev(4);
    let mut j = RingJournal::open(device, 0, 0, 1).unwrap();
    for _ in 0..4 {
        j.append(b"z").unwrap();
    }
    assert_eq!(j.used_blocks(), 4);
    match j.append(b"overflow") {
        Err(MetaDbError::OutOfSpace) => {}
        other => panic!("expected OutOfSpace when ring full, got {other:?}"),
    }
}

#[test]
fn prune_frees_blocks_and_advances_head() {
    let device = dev(8);
    let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
    for i in 0..5 {
        j.append(format!("r{i}").as_bytes()).unwrap(); // seqs 1..=5
    }
    assert_eq!(j.used_blocks(), 5);
    // Prune everything through seq 3 → head advances past 3 records.
    let new_head = j.prune(3).unwrap();
    assert_eq!(new_head, 3);
    assert_eq!(j.ring_head(), 3);
    assert_eq!(j.used_blocks(), 2);
    // Replay from the new head sees only seqs 4,5.
    let got = collect(&device, new_head, 3);
    assert_eq!(got, vec![(4, b"r3".to_vec()), (5, b"r4".to_vec())]);
}

#[test]
fn wrap_around_reuses_pruned_blocks() {
    // 4 blocks. Fill, prune 2, then append 2 more that must wrap into the
    // freed head blocks. Replay from the (advanced) head must see them in order.
    let device = dev(4);
    let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
    j.append(b"a").unwrap(); // seq1 @ blk0
    j.append(b"b").unwrap(); // seq2 @ blk1
    j.append(b"c").unwrap(); // seq3 @ blk2
    j.append(b"d").unwrap(); // seq4 @ blk3
    let head = j.prune(2).unwrap(); // free blk0,blk1; head=2
    assert_eq!(head, 2);
    assert_eq!(j.used_blocks(), 2);
    // Now append two more: seq5 wraps to blk0, seq6 to blk1.
    assert_eq!(j.append(b"e").unwrap(), 5);
    assert_eq!(j.append(b"f").unwrap(), 6);
    assert_eq!(j.used_blocks(), 4);

    // Replay from the current head (2) must yield seqs 3..=6 in order,
    // straddling the ring wrap.
    let got = collect(&device, j.ring_head(), 2);
    assert_eq!(
        got,
        vec![
            (3, b"c".to_vec()),
            (4, b"d".to_vec()),
            (5, b"e".to_vec()),
            (6, b"f".to_vec()),
        ]
    );
    // And a fresh open rediscovers the wrapped tail correctly.
    let j2 = RingJournal::open(device, j.ring_head(), 2, 7).unwrap();
    assert_eq!(j2.used_blocks(), 4);
    assert_eq!(j2.next_seq(), 7);
}

#[test]
fn an_empty_ring_that_has_wrapped_reopens_empty() {
    let device = dev(4);
    let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
    for seq in 1..=6 {
        assert_eq!(j.append(b"old").unwrap(), seq);
        j.prune(seq).unwrap();
    }
    let head = j.ring_head();
    assert_eq!(head, 2);
    let mut j = RingJournal::open(device.clone(), head, 6, 7).unwrap();
    assert_eq!(j.used_blocks(), 0);
    assert!(collect(&device, head, 6).is_empty());
    for seq in 7..=10 {
        assert_eq!(j.append(b"new").unwrap(), seq);
        let replayed = collect(&device, head, 6);
        assert!(replayed.iter().map(|(seq, _)| *seq).eq(7..=seq));
    }
    assert!(matches!(j.append(b"one more"), Err(MetaDbError::OutOfSpace)));

    // Full of records that no checkpoint covers is something else.
    let mut j = RingJournal::open(device, head, 6, 11).unwrap();
    assert_eq!(j.used_blocks(), 4);
    assert!(matches!(j.append(b"one more"), Err(MetaDbError::OutOfSpace)));
}

/// Of the last lap only the beginning is whole: what was being appended when the power went
/// is there in part. The next record goes to where the head is all the same.
#[test]
fn an_empty_ring_with_a_gap_in_the_last_lap_reopens_empty() {
    for (gap, durable) in (0..8).flat_map(|gap| (8..=11).map(move |durable| (gap, durable))) {
        let device = dev(8);
        let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
        for seq in 1..=durable {
            assert_eq!(j.append(b"old").unwrap(), seq);
            j.prune(seq).unwrap();
        }
        let head = j.ring_head();
        device.write_block((head + gap) % 8, &[0xEE; BLOCK_SIZE]).unwrap();
        let mut j = RingJournal::open(device.clone(), head, durable, durable + 1).unwrap();
        assert_eq!((j.used_blocks(), j.next_seq()), (0, durable + 1), "gap at {gap}");
        assert_eq!(j.append(b"new").unwrap(), durable + 1);
        assert_eq!(collect(&device, head, durable), [(durable + 1, b"new".to_vec())]);
        assert_eq!(RingJournal::recover(&device, head, durable).unwrap(), RingRecovery::default());
    }
}

/// Records that the manifest covers are kept until the next prune, and count.
#[test]
fn covered_records_that_were_not_pruned_stay() {
    let device = dev(8);
    let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
    for seq in 1..=5 {
        assert_eq!(j.append(b"old").unwrap(), seq);
    }
    j.prune(2).unwrap();
    for durable in [2, 4, 5] {
        let j = RingJournal::open(device.clone(), j.ring_head(), durable, 6).unwrap();
        assert_eq!((j.used_blocks(), j.next_seq()), (3, 6), "{durable}");
    }
}

/// A ring with one block that cannot be read, and a count of the reads.
struct Flaky {
    ring: MemJournalDevice,
    unreadable: u64,
    reads: Mutex<usize>,
}

impl JournalDevice for Flaky {
    fn block_count(&self) -> u64 {
        self.ring.block_count()
    }
    fn read_blocks(&self, idx: u64, buf: &mut [u8]) -> Result<()> {
        *self.reads.lock() += 1;
        let blocks = idx..idx + (buf.len() / BLOCK_SIZE) as u64;
        if blocks.contains(&self.unreadable) {
            return Err(std::io::Error::other("unreadable").into());
        }
        self.ring.read_blocks(idx, buf)
    }
    fn write_block(&self, idx: u64, buf: &[u8]) -> Result<()> {
        self.ring.write_block(idx, buf)
    }
    fn flush(&self) -> Result<()> {
        Ok(())
    }
}

/// Thousands of records of all sizes across the end of the ring: read in large
/// pieces, and a bad block in the free part does not get in the way.
#[test]
fn a_long_replay_reads_ahead_and_stops_at_the_tail() {
    let flaky = Arc::new(Flaky {
        ring: MemJournalDevice::new(6000),
        unreadable: 4400,
        reads: Mutex::new(0),
    });
    let device: Arc<dyn JournalDevice> = flaky.clone();
    let body = |seq: u64| vec![seq as u8; (seq as usize * 977) % (3 * BLOCK_SIZE)];
    let mut j = RingJournal::open(device.clone(), 4500, 0, 1).unwrap();
    let mut last = 0;
    while j.used_blocks() < 5850 {
        last = j.append(&body(last + 1)).unwrap();
    }
    assert!(j.used_blocks() < 5900, "the bad block stays free");
    *flaky.reads.lock() = 0;
    let replayed = collect(&device, 4500, 100);
    assert!(replayed.into_iter().eq((101..=last).map(|seq| (seq, body(seq)))));
    let reads = *flaky.reads.lock();
    assert!(reads < last as usize / 20, "{reads} reads for {last} records");
    assert_eq!(j.prune(last - 5).unwrap(), j.ring_head());
    assert_eq!(collect(&device, j.ring_head(), last - 5).len(), 5);
}

#[test]
fn frame_is_wire_compatible_with_file_journal() {
    // The ring writes the same seq|len|crc|body frame the file journal + WAL
    // use, so a body round-trips byte-identically.
    let device = dev(8);
    let mut j = RingJournal::open(device.clone(), 0, 0, 1).unwrap();
    let body = crate::lifecycle_log::op::encode(&LifecycleOp::PromotionComplete { vol_ord: 7 });
    j.append(&body).unwrap();
    let got = collect(&device, 0, 0);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].1, body);
    let decoded = crate::lifecycle_log::op::decode(&got[0].1).unwrap();
    assert!(matches!(
        decoded,
        LifecycleOp::PromotionComplete { vol_ord: 7 }
    ));
}

/// Records on a device with two copies of each block, which can be damaged one by
/// one.
mod two_copies {
    use super::*;
    use crate::testing::two_copies::{Damage, TwoCopies};

    const RING: usize = 32;
    const DAMAGES: [Damage; 4] = [
        Damage::Bit,
        Damage::Garbage,
        Damage::Zeros,
        // Not written by the tests.
        Damage::Other(RING),
    ];

    fn on(two: &Arc<TwoCopies>) -> Arc<dyn JournalDevice> {
        two.window(0, RING)
    }

    fn body(seq: u64, blocks: usize) -> Vec<u8> {
        vec![seq as u8; blocks * BLOCK_SIZE - WAL_HEADER_SIZE - 8]
    }

    /// Records from number 1 on, that many blocks long, from the start of the ring.
    fn written(blocks: &[usize]) -> Arc<TwoCopies> {
        let two = TwoCopies::new(RING + 1, 1);
        for copy in 0..2 {
            two.put(copy, RING, &[0xEE; BLOCK_SIZE]);
        }
        let mut ring = RingJournal::open(on(&two), 0, 0, 1).unwrap();
        for (seq, &blocks) in (1..).zip(blocks) {
            assert_eq!(ring.append(&body(seq, blocks)).unwrap(), seq);
        }
        two
    }

    fn recover(two: &Arc<TwoCopies>) -> RingRecovery {
        RingJournal::recover(&on(two), 0, 0).unwrap()
    }

    fn assert_has(two: &Arc<TwoCopies>, blocks: &[usize]) {
        // Several times, since a read gets one copy or the other.
        for _ in 0..8 {
            let records = collect(&on(two), 0, 0);
            let expected: Vec<_> = (1..).zip(blocks).map(|(seq, &n)| (seq, body(seq, n))).collect();
            assert!(records == expected, "{:?}", records.iter().map(|r| r.0).collect::<Vec<_>>());
        }
    }

    fn assert_same(two: &TwoCopies) {
        assert!((0..RING).all(|block| two.is_same(block)));
    }

    #[test]
    fn a_record_damaged_in_one_copy_is_taken_from_the_other() {
        let blocks = [1, 3, 1, 2];
        let used: usize = blocks.iter().sum();
        let whole = written(&blocks);
        for damage in DAMAGES {
            for block in 0..used {
                for copy in 0..2 {
                    let two = whole.fork();
                    two.damage(copy, block, damage);
                    let last = block >= used - 2;
                    // The last one may have been on its way to that copy.
                    let repaired = u64::from(!last);
                    assert_eq!(recover(&two), RingRecovery { repaired, lost: None });
                    assert_same(&two);
                    assert_has(&two, &blocks);
                }
            }
            // Every record in another copy than the next, and within them too.
            let two = whole.fork();
            for block in 0..used {
                two.damage(block % 2, block, damage);
            }
            assert_eq!(recover(&two), RingRecovery { repaired: 3, lost: None });
            assert_same(&two);
            assert_has(&two, &blocks);
        }
    }

    /// Half of the last record here, the other half there, or all of it in one only:
    /// it is taken, and no crash later on ends the journal in front of it.
    #[test]
    fn the_last_record_may_be_in_one_copy_only() {
        let before = written(&[1, 2]);
        let after = before.fork();
        RingJournal::open(on(&after), 0, 0, 3).unwrap().append(&body(3, 3)).unwrap();
        for arrived in 0..1 << 6 {
            let two = before.fork();
            for (i, block) in (0..6).map(|i| (i, 3 + i / 2)) {
                if arrived & 1 << i != 0 {
                    two.put(i % 2, block, &after.block(i % 2, block));
                }
            }
            let is_whole = (0..3).all(|block| arrived >> (2 * block) & 3 != 0);
            let expected: &[usize] = if is_whole { &[1, 2, 3] } else { &[1, 2] };
            assert_eq!(recover(&two), RingRecovery::default(), "{arrived:b}");
            assert_has(&two, expected);
            for _ in 0..4 {
                let two = two.crash();
                assert_eq!(recover(&two), RingRecovery::default());
                assert_has(&two, expected);
            }
            // And it goes on behind it.
            let next = expected.len() as u64 + 1;
            let mut ring = RingJournal::open(on(&two), 0, 0, 1).unwrap();
            assert_eq!(ring.append(&body(next, 1)).unwrap(), next);
            assert_has(&two, &[expected, &[1]].concat());
        }
    }

    #[test]
    fn a_record_damaged_in_both_copies_is_lost_if_there_are_more_behind_it() {
        let blocks = [1, 3, 1, 2];
        let whole = written(&blocks);
        // By number: the block it starts at.
        for (seq, at) in [(1, 0), (2, 1), (3, 4)] {
            for damage in DAMAGES {
                let two = whole.fork();
                two.damage(0, at, damage);
                two.damage(1, at, damage);
                assert_eq!(recover(&two).lost, Some(seq), "{seq} {damage:?}");
                // Without it, those behind it are gone for good too.
                RingJournal::erase_behind(&on(&two), 0, 0).unwrap();
                assert_eq!(recover(&two), RingRecovery::default());
                let left = &blocks[..seq as usize - 1];
                assert_has(&two, left);
                let mut ring = RingJournal::open(on(&two), 0, 0, 1).unwrap();
                ring.append(&body(seq, blocks[seq as usize - 1])).unwrap();
                assert_has(&two, &blocks[..seq as usize]);
            }
        }
        // Behind the last one there is nothing: as if it had not been finished.
        for damage in DAMAGES {
            let two = whole.fork();
            two.damage(0, 5, damage);
            two.damage(1, 6, damage);
            assert_eq!(recover(&two).lost, None);
            assert_has(&two, &blocks);
            for copy in 0..2 {
                two.damage(copy, 6, damage);
            }
            assert_eq!(recover(&two).lost, None);
            assert_has(&two, &blocks[..3]);
        }
    }

    /// The number is all that tells an old record from a new one, and the checksum
    /// of the body does not cover it.
    #[test]
    fn a_damaged_number_is_noticed() {
        let two = written(&[1, 1, 1]);
        // An empty ring, with an old record at the head.
        for (head, durable) in [(0, 1), (1, 1), (2, 3), (0, 0)] {
            let live = collect(&on(&two), head, durable);
            for bit in 0..64 {
                for block in 0..4 {
                    for copy in 0..2 {
                        let two = two.fork();
                        let mut damaged = two.block(copy, block);
                        damaged[bit / 8] ^= 1 << (bit % 8);
                        two.put(copy, block, &damaged);
                        let found = RingJournal::recover(&on(&two), head, durable).unwrap();
                        assert_eq!(found.lost, None, "{head} {block} {bit}");
                        assert_eq!(collect(&on(&two), head, durable), live);
                    }
                }
            }
        }
        // Records that older versions wrote have less behind the body, or nothing.
        for check in [header_check_without_place, |_: &[u8]| [0; 8]] {
            let two = two.fork();
            for copy in 0..2 {
                for block in 0..3 {
                    make_old(&two, copy, block, check);
                }
            }
            assert_eq!(collect(&on(&two), 0, 0).len(), 3);
        }
    }

    /// A block that a disk has put where another one belongs is whole, and at the head,
    /// where covered records may still be, its number can look right too.
    #[test]
    fn a_record_in_the_wrong_place_is_not_taken() {
        let whole = written(&[1, 1, 2, 1, 1]);
        for durable in 0..=5 {
            let live = collect(&on(&whole), 0, durable);
            assert_eq!(live.len() as u64, 5 - durable);
            for (from, to) in (0..8).flat_map(|from| (0..8).map(move |to| (from, to))) {
                for copy in 0..2 {
                    let two = whole.fork();
                    two.damage(copy, to, Damage::Other(from));
                    let context = format!("{from} at {to}, durable {durable}");
                    for _ in 0..2 {
                        let found = RingJournal::recover(&on(&two), 0, durable).unwrap();
                        assert_eq!(found.lost, None, "{context}");
                        assert!(collect(&on(&two), 0, durable) == live, "{context}");
                    }
                    let mut ring = RingJournal::open(on(&two), 0, durable, 1).unwrap();
                    assert_eq!((ring.used_blocks(), ring.next_seq()), (6, 6), "{context}");
                    ring.append(&body(6, 1)).unwrap();
                    assert_eq!(collect(&on(&two), 0, 5), [(6, body(6, 1))], "{context}");
                }
            }
        }
        // With nothing in place of it that is right, what is behind it is not lost in silence.
        let without_place = whole.fork();
        for copy in 0..2 {
            for block in [0, 1, 2, 4, 5] {
                make_old(&without_place, copy, block, header_check_without_place);
            }
        }
        for (two, lost) in [(whole, 2), (without_place, 3)] {
            two.damage(0, 0, Damage::Garbage);
            two.damage(1, 0, Damage::Other(1));
            assert_eq!(RingJournal::recover(&on(&two), 0, 1).unwrap().lost, Some(lost));
        }
    }

    /// Turn the record at `block` into one of an older version, by what that has behind
    /// the body.
    fn make_old(two: &TwoCopies, copy: usize, block: usize, check: fn(&[u8]) -> [u8; 8]) {
        let mut record = two.block(copy, block);
        let end = WAL_HEADER_SIZE + parse_header(&record).1 as usize;
        // Those of more than one block have it in the last one.
        let last = block + end / BLOCK_SIZE;
        let check = check(&record);
        if last > block {
            record = two.block(copy, last);
        }
        let behind = &mut record[end % BLOCK_SIZE..][..8];
        assert_eq!(behind[..4], *b"HERE");
        behind.copy_from_slice(&check);
        two.put(copy, last, &record);
    }

    /// One that was being written when everything stopped, and that a disk has put
    /// elsewhere, was never durable.
    #[test]
    fn an_unfinished_record_in_the_wrong_place_is_no_loss() {
        // An empty ring, one with a record, and one with a record that is covered.
        for (head, durable) in [(2, 2), (1, 1), (1, 2)] {
            for to in 0..RING {
                let two = written(&[1, 1, 1]);
                let live = collect(&on(&two), head, durable);
                let content = two.block(0, 2);
                for copy in 0..2 {
                    two.damage(copy, 2, Damage::Zeros);
                }
                two.put(1, to, &content);
                let found = RingJournal::recover(&on(&two), head, durable).unwrap();
                assert_eq!(found.lost, None, "{head} {durable} {to}");
                let left = live.len() - usize::from(to != 2);
                assert_eq!(collect(&on(&two), head, durable), live[..left], "{head} {durable} {to}");
            }
        }
    }

    /// Old records of the last lap behind the tail are none that is missing.
    #[test]
    fn what_is_left_of_the_last_lap_is_no_loss() {
        let two = TwoCopies::new(RING + 1, 5);
        let mut ring = RingJournal::open(on(&two), 0, 0, 1).unwrap();
        let mut seq = 0;
        for n in 0..200 {
            seq = ring.append(&body(seq + 1, 1 + n % 5)).unwrap();
            if n % 4 == 3 {
                ring.prune(seq - 2).unwrap();
            }
            let head = ring.ring_head();
            let durable = ring.records.front().unwrap().0 - 1;
            let live = collect(&on(&two), head, durable);
            for image in [two.fork(), two.crash()] {
                // Of the live ones, damage a copy.
                image.damage(n % 2, head as usize, Damage::Bit);
                let found = RingJournal::recover(&on(&image), head, durable).unwrap();
                assert_eq!(found.lost, None, "{n}");
                assert_eq!(collect(&on(&image), head, durable), live, "{n}");
            }
        }
    }

    #[test]
    fn a_check_repairs_live_records_only() {
        let two = written(&[1, 3, 1, 2]);
        let mut ring = RingJournal::open(on(&two), 0, 0, 1).unwrap();
        assert_eq!(ring.check().unwrap(), (0, vec![]));
        two.damage(0, 0, Damage::Bit);
        two.damage(1, 2, Damage::Garbage);
        two.damage(0, 6, Damage::Zeros);
        assert_eq!(ring.check().unwrap(), (3, vec![]));
        assert_same(&two);
        assert_eq!(ring.check().unwrap(), (0, vec![]));
        for copy in 0..2 {
            two.damage(copy, 3, Damage::Garbage);
        }
        assert_eq!(ring.check().unwrap(), (0, vec![2]));
        // With a checkpoint nobody needs it any more. Where it ends is known without it.
        assert_eq!(ring.prune_target(2).unwrap(), 4);
        assert_eq!(ring.prune(2).unwrap(), 4);
        assert_eq!(ring.check().unwrap(), (0, vec![]));
        assert_eq!(ring.used_blocks(), 3);
        assert_eq!(collect(&on(&two), 4, 2), [(3, body(3, 1)), (4, body(4, 2))]);
    }
}
