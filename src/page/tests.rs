use super::*;

#[test]
fn header_round_trip() {
    let h = PageHeader {
        page_type: PageType::L2pLeaf,
        version: PAGE_VERSION,
        key_count: 42,
        flags: 0xDEAD_BEEF,
        generation: 0x1234_5678_9ABC_DEF0,
        birth_lsn: 0x0FED_CBA9_8765_4321,
    };
    let mut p = Page::zeroed();
    p.write_header(&h);
    p.seal();
    let read = p.header().unwrap();
    assert_eq!(read.page_type, h.page_type);
    assert_eq!(read.version, h.version);
    assert_eq!(read.key_count, h.key_count);
    assert_eq!(read.flags, h.flags);
    assert_eq!(read.generation, h.generation);
    assert_eq!(read.birth_lsn, h.birth_lsn);
    // generation and birth_lsn occupy distinct header slots (16 and 24)
    // and round-trip independently.
    assert_eq!(p.generation(), h.generation);
    assert_eq!(p.birth_lsn(), h.birth_lsn);
}

#[test]
fn verify_succeeds_on_sealed_page() {
    let mut p = Page::new(PageHeader::new(PageType::L2pLeaf, 1));
    p.payload_mut()[0..4].copy_from_slice(b"test");
    p.seal();
    p.verify(7).unwrap();
}

#[test]
fn verify_catches_payload_bit_flip() {
    let mut p = Page::new(PageHeader::new(PageType::L2pLeaf, 1));
    p.payload_mut()[0] = 0xAB;
    p.seal();
    assert!(p.verify(0).is_ok());

    p.bytes_mut()[100] ^= 0x01;
    match p.verify(42).unwrap_err() {
        MetaDbError::PageChecksumMismatch { page_id, .. } => {
            assert_eq!(page_id, 42);
        }
        e => panic!("wrong error: {e}"),
    }
}

#[test]
fn verify_catches_header_bit_flip() {
    let mut p = Page::new(PageHeader::new(PageType::L2pLeaf, 1));
    p.seal();
    assert!(p.verify(0).is_ok());
    p.set_key_count(999); // not resealed
    assert!(matches!(
        p.verify(0).unwrap_err(),
        MetaDbError::PageChecksumMismatch { .. }
    ));
}

#[test]
fn crc_is_independent_of_crc_field_contents() {
    let mut p = Page::new(PageHeader::new(PageType::L2pLeaf, 1));
    p.seal();
    let crc1 = p.compute_crc();
    put_u32_le(&mut p.bytes[..], OFF_CRC, 0xFFFF_FFFF);
    let crc2 = p.compute_crc();
    assert_eq!(crc1, crc2, "CRC must be identical regardless of CRC field");
}

#[test]
fn magic_mismatch_reports_page_id() {
    let mut p = Page::new(PageHeader::new(PageType::L2pLeaf, 1));
    p.seal();
    put_u32_le(&mut p.bytes[..], OFF_MAGIC, 0xDEAD_BEEF);
    match p.verify(42).unwrap_err() {
        MetaDbError::PageMagicMismatch { page_id, found } => {
            assert_eq!(page_id, 42);
            assert_eq!(found, 0xDEAD_BEEF);
        }
        e => panic!("wrong error: {e}"),
    }
}

#[test]
fn version_mismatch_reports_page_id() {
    let mut p = Page::new(PageHeader::new(PageType::L2pLeaf, 1));
    p.bytes_mut()[OFF_VERSION] = 99;
    p.seal();
    match p.verify(42).unwrap_err() {
        MetaDbError::PageVersionUnsupported { page_id, version } => {
            assert_eq!(page_id, 42);
            assert_eq!(version, 99);
        }
        e => panic!("wrong error: {e}"),
    }
}

#[test]
fn page_type_round_trip() {
    for t in [
        PageType::Free,
        PageType::L2pLeaf,
        PageType::L2pInternal,
        PageType::LsmData,
        PageType::FreeListNode,
        PageType::Manifest,
    ] {
        assert_eq!(PageType::from_u8(t as u8).unwrap(), t);
    }
    assert!(PageType::from_u8(99).is_err());
}

#[test]
fn crc_is_deterministic_and_sensitive() {
    let make = |seed: u8| {
        let mut p = Page::new(PageHeader::new(PageType::L2pLeaf, 100));
        p.payload_mut()[..8].copy_from_slice(&[seed; 8]);
        p.seal();
        p
    };
    let a1 = make(1);
    let a2 = make(1);
    let b = make(2);
    assert_eq!(a1.compute_crc(), a2.compute_crc());
    assert_ne!(a1.compute_crc(), b.compute_crc());
}

#[test]
fn empty_page_verify_fails() {
    let p = Page::zeroed();
    assert!(matches!(
        p.verify(0).unwrap_err(),
        MetaDbError::PageMagicMismatch { .. }
    ));
}

#[test]
fn type_header_access_is_disjoint_from_payload() {
    let mut p = Page::new(PageHeader::new(PageType::L2pLeaf, 1));
    p.type_header_mut()
        .copy_from_slice(&[0xAAu8; TYPE_HEADER_SIZE]);
    p.payload_mut().fill(0x55);
    p.seal();
    assert!(p.verify(0).is_ok());
    assert_eq!(p.type_header(), &[0xAAu8; TYPE_HEADER_SIZE]);
    assert_eq!(p.payload()[0], 0x55);
}

mod seals {
    use super::*;

    const AT: PageId = 1000;

    fn page(kind: PageType, generation: u64, content: u8) -> Page {
        let mut p = Page::new(PageHeader::new(kind, generation));
        p.payload_mut()[0] = content;
        p.seal();
        p
    }

    fn sealed(place: PageId, epoch: u64, content: u8) -> Page {
        let mut p = page(PageType::PagedLeaf, 0, content);
        p.seal_at(place, epoch);
        p
    }

    fn newest(seals: Seals, copies: &[&Page]) -> Option<(usize, bool)> {
        let copies: Vec<&[u8]> = copies.iter().map(|page| &page.bytes()[..]).collect();
        let found = seals.newest_copy(AT, &copies);
        // The order of the copies does not matter, but where the first one is right.
        let backwards: Vec<&[u8]> = copies.iter().rev().copied().collect();
        let other = seals.newest_copy(AT, &backwards);
        let content = |copies: &[&[u8]], found: Option<(usize, bool)>| {
            found.map(|(i, sure)| (sure.then(|| copies[i].to_vec()), sure))
        };
        assert_eq!(content(&copies, found), content(&backwards, other));
        found
    }

    #[test]
    fn a_page_of_another_place_is_wrong() {
        let seals = Seals { epoch: 9, since: 1 };
        assert!(seals.verify(sealed(AT, 5, 1).bytes(), AT).is_ok());
        let near = (AT - 250..AT + 251).filter(|&place| place != AT);
        let powers = (0..40).map(|shift| AT + (1 << shift));
        for place in near.chain(powers) {
            let error = seals.verify(sealed(place, 5, 1).bytes(), AT).unwrap_err();
            assert!(matches!(error, MetaDbError::Corruption(_)), "{place}");
        }
        // What is not noticed.
        assert!(seals.verify(sealed(AT + 251, 5, 1).bytes(), AT).is_ok());
        // From before all pages had one: it may be a copied one.
        let later = Seals { epoch: 9, since: 6 };
        assert!(later.verify(sealed(AT + 1, 5, 1).bytes(), AT).is_ok());
        assert!(later.verify(sealed(AT + 1, 6, 1).bytes(), AT).is_err());
        // Of a database that was there before, like any other page.
        assert!(seals.verify(sealed(AT + 1, 10, 1).bytes(), AT).is_ok());
        // Without a seal there is nothing to know.
        assert!(seals.verify(page(PageType::PagedLeaf, 0, 1).bytes(), AT).is_ok());
    }

    #[test]
    fn the_newer_of_two_whole_copies_is_taken() {
        let seals = Seals { epoch: 9, since: 1 };
        let (old, new) = (sealed(AT, 7, 1), sealed(AT, 8, 2));
        assert_eq!(newest(seals, &[&old, &new]), Some((1, true)));
        assert_eq!(newest(seals, &[&old, &old]), Some((0, true)));
        assert_eq!(newest(seals, &[&old, &sealed(AT, 9, 3), &new]), Some((1, true)));
        // From before the same manifest: nobody knows.
        assert_eq!(newest(seals, &[&new, &sealed(AT, 8, 3)]).unwrap().1, false);
        // But that does not matter if there is one that is newer than both.
        let next = sealed(AT, 9, 4);
        assert_eq!(newest(seals, &[&new, &sealed(AT, 8, 3), &next]), Some((2, true)));
        // One that is from no manifest yet was there before this database.
        assert_eq!(newest(seals, &[&old, &sealed(AT, 10, 3)]), Some((0, true)));
        // A damaged one or one of another place is no choice, however new.
        let mut damaged = next.clone();
        damaged.payload_mut()[9] ^= 1;
        assert_eq!(newest(seals, &[&damaged, &old]), Some((1, true)));
        assert_eq!(newest(seals, &[&sealed(AT + 1, 9, 1), &old]), Some((1, true)));
        assert_eq!(newest(seals, &[&damaged, &Page::zeroed()]), None);
    }

    #[test]
    fn without_seals_only_what_is_written_in_place_says_when() {
        let seals = Seals { epoch: 9, since: 9 };
        let leaf = |generation| page(PageType::PagedLeaf, generation, generation as u8);
        assert_eq!(newest(seals, &[&leaf(7), &leaf(8)]).unwrap().1, false);
        for kind in [PageType::Manifest, PageType::ManifestCatalog] {
            let (old, new) = (page(kind, 7, 1), page(kind, 8, 1));
            assert_eq!(newest(seals, &[&old, &new]), Some((1, true)));
            assert_eq!(newest(seals, &[&old, &page(kind, 7, 2)]).unwrap().1, false);
        }
        // One without a seal is older than one with its own.
        assert_eq!(newest(seals, &[&sealed(AT, 3, 1), &leaf(8)]), Some((0, true)));
    }

    #[test]
    fn a_zero_copy_is_unwritten_unless_another_has_remains_of_a_page() {
        let seals = Seals { epoch: 9, since: 1 };
        let is_unwritten = |copies: &[&Page]| {
            let copies: Vec<&[u8]> = copies.iter().map(|page| &page.bytes()[..]).collect();
            seals.is_unwritten(AT, &copies)
        };
        let zero = Page::zeroed();
        let mut garbage = Page::zeroed();
        garbage.bytes_mut().fill(0xA7);
        let mut damaged = sealed(AT, 5, 1);
        damaged.payload_mut()[9] ^= 1;
        assert!(is_unwritten(&[&zero, &zero]));
        assert!(is_unwritten(&[&garbage, &zero]));
        assert!(is_unwritten(&[&zero, &sealed(AT + 1, 5, 1)]));
        assert!(!is_unwritten(&[&zero, &damaged]));
        assert!(!is_unwritten(&[&garbage, &garbage]));
    }

    /// The number has 24 bits. Pages from before it came round are told apart as
    /// long as no more than that lie between them.
    #[test]
    fn the_number_may_come_round() {
        let epoch = (1 << 24) + 5;
        let seals = Seals { epoch, since: 1 };
        let (old, new) = (sealed(AT, epoch - 10, 1), sealed(AT, epoch - 1, 2));
        assert_eq!(newest(seals, &[&old, &new]), Some((1, true)));
        assert!(seals.verify(sealed(AT + 1, epoch - 10, 1).bytes(), AT).is_err());
    }
}
