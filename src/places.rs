//! Pages of different sizes for a table over dense keys.
//!
//! The mappings and the reference counts are kept encoded, so how many of them
//! fit a page depends on what they are. The larger the part of the table that a
//! page covers, the fewer pages there are and the fewer a change writes. So the
//! keys are taken in groups of `n` slots, `n` a power of two, and a page covers
//! one slot or two, four … up to all `n`, at a multiple of its own size.
//!
//! The entries of one slot always fit a page. A page that overflows is halved
//! until the parts fit. Pages are joined only when an operation rewrites all of
//! them anyway, and only if the result leaves some room: otherwise the next few
//! writes would halve it again.
//!
//! A page never moves: what it covers is fixed for as long as its id is in use,
//! so whoever still reads an older version of the table finds what it expects.

use std::ops::Range;

use crate::error::Result;
use crate::page::PAGE_PAYLOAD_SIZE;
use crate::types::PageId;

/// Most of a page's payload that pages being joined may fill.
const JOINED_ROOM: usize = PAGE_PAYLOAD_SIZE / 4 * 3;

/// `slots` slots of a group, from slot `first` on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Place {
    pub(crate) first: usize,
    pub(crate) slots: usize,
}

impl Place {
    pub(crate) fn range(self) -> Range<usize> {
        self.first..self.first + self.slots
    }

    fn halves(self) -> [Self; 2] {
        let slots = self.slots / 2;
        [self.first, self.first + slots].map(|first| Self { first, slots })
    }
}

/// The pages of a table that has the page `pids[slot]` for each slot, `hole` if
/// there is none.
pub(crate) fn pages_of(
    pids: &[PageId],
    hole: PageId,
) -> impl Iterator<Item = (Place, PageId)> + '_ {
    let mut slot = 0;
    std::iter::from_fn(move || {
        while pids.get(slot) == Some(&hole) {
            slot += 1;
        }
        let first = slot;
        let pid = *pids.get(first)?;
        let slots = pids[first..].iter().take_while(|&&p| p == pid).count();
        slot += slots;
        Some((Place { first, slots }, pid))
    })
}

/// Divide a group into new pages. `pids` are the ones it has, and `known` tells
/// the slots whose entries are at hand; all others belong to pages that stay.
///
/// `fits(place, room)` makes the page for `place` if it needs no more than
/// `room` bytes of payload. For a single slot it must not say no.
pub(crate) fn divide(
    pids: &[PageId],
    hole: PageId,
    known: &[bool],
    fits: &mut impl FnMut(Place, usize) -> Result<bool>,
) -> Result<()> {
    debug_assert!(pids.len() == known.len() && pids.len().is_power_of_two());
    let group = Place { first: 0, slots: pids.len() };
    divide_place(group, pids, hole, known, fits)
}

fn divide_place(
    place: Place,
    pids: &[PageId],
    hole: PageId,
    known: &[bool],
    fits: &mut impl FnMut(Place, usize) -> Result<bool>,
) -> Result<()> {
    if known[place.range()].iter().all(|&known| known) {
        let joined = pages_of(&pids[place.range()], hole).nth(1).is_some();
        let room = if joined { JOINED_ROOM } else { PAGE_PAYLOAD_SIZE };
        if fits(place, room)? {
            return Ok(());
        }
        debug_assert!(place.slots > 1, "one slot always fits");
    }
    if place.slots == 1 {
        return Ok(());
    }
    place.halves().into_iter().try_for_each(|half| divide_place(half, pids, hole, known, fits))
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOLE: PageId = 0;

    /// Divide with entries of `size[slot]` bytes per slot.
    fn divided(pids: &[PageId], known: &[bool], size: &[usize]) -> Vec<(usize, usize)> {
        let mut out = Vec::new();
        divide(pids, HOLE, known, &mut |place, room| {
            let fits = size[place.range()].iter().sum::<usize>() <= room;
            if fits {
                out.push((place.first, place.slots));
            }
            Ok(fits)
        })
        .unwrap();
        out
    }

    #[test]
    fn a_group_is_one_page_if_it_fits_and_halves_if_not() {
        let all = [true; 8];
        assert_eq!(divided(&[HOLE; 8], &all, &[100; 8]), [(0, 8)]);
        assert_eq!(divided(&[HOLE; 8], &all, &[1000; 8]), [(0, 4), (4, 4)]);
        let uneven = [4000, 4000, 10, 10, 10, 10, 10, 10];
        assert_eq!(divided(&[HOLE; 8], &all, &uneven), [(0, 1), (1, 1), (2, 2), (4, 4)]);
    }

    #[test]
    fn pages_are_joined_only_if_that_leaves_room() {
        let all = [true; 4];
        // 3600 bytes: a page that has them keeps them, but two are not joined.
        assert_eq!(divided(&[7; 4], &all, &[900; 4]), [(0, 4)]);
        assert_eq!(divided(&[7, 7, 8, 8], &all, &[900; 4]), [(0, 2), (2, 2)]);
        assert_eq!(divided(&[7, 7, 8, 8], &all, &[500; 4]), [(0, 4)]);
        // One page and a hole are not two pages.
        assert_eq!(divided(&[7, 7, HOLE, HOLE], &all, &[900; 4]), [(0, 4)]);
    }

    #[test]
    fn pages_that_stay_are_left_alone() {
        let known = [true, true, false, false];
        assert_eq!(divided(&[7, 7, 8, 8], &known, &[10; 4]), [(0, 2)]);
        assert_eq!(divided(&[7, 7, 8, 8], &[false; 4], &[10; 4]), []);
    }

    #[test]
    fn pages_of_a_table() {
        let pids = [HOLE, 5, 6, 6, HOLE, HOLE, 7, 7];
        let pages: Vec<_> = pages_of(&pids, HOLE).map(|(p, pid)| (p.first, p.slots, pid)).collect();
        assert_eq!(pages, [(1, 1, 5), (2, 2, 6), (6, 2, 7)]);
        assert_eq!(pages_of(&[HOLE; 4], HOLE).count(), 0);
    }
}
