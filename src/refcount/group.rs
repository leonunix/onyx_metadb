//! Rewriting one group of blocks: the counts of the pages that a fold changes.

use super::delta::Pending;
use super::page::{
    Counts, GROUP_PBAS, GROUP_RUNS, GROUP_SLOTS, SLOT_PBAS, codes_of, page_of, size_of,
};
use crate::error::Result;
use crate::page::Page;
use crate::places::{Place, divide};
use crate::types::{Lsn, PageId};

const SLOT_RUNS: usize = GROUP_RUNS / GROUP_SLOTS;

/// Page table entry of blocks that never had a count.
pub(super) const HOLE: PageId = 0;

pub(super) struct Group {
    counts: Box<[u32; GROUP_PBAS]>,
    /// Slots whose counts are in `counts`, all others belong to pages that stay.
    known: [bool; GROUP_SLOTS],
    /// The LSN of the page each slot is from.
    read: [Lsn; GROUP_SLOTS],
    /// The LSN each slot is going to have, `None` for a hole.
    lsn: [Option<Lsn>; GROUP_SLOTS],
    changed: bool,
}

impl Default for Group {
    fn default() -> Self {
        Self {
            counts: Box::new([0; GROUP_PBAS]),
            known: [false; GROUP_SLOTS],
            read: [0; GROUP_SLOTS],
            lsn: [None; GROUP_SLOTS],
            changed: false,
        }
    }
}

fn blocks(place: Place) -> std::ops::Range<usize> {
    place.first * SLOT_PBAS..(place.first + place.slots) * SLOT_PBAS
}

impl Group {
    /// Start with a group that has the pages `pids`: nothing is known but the
    /// holes.
    pub(super) fn reset(&mut self, pids: &[PageId; GROUP_SLOTS]) {
        self.read = [0; GROUP_SLOTS];
        self.lsn = [None; GROUP_SLOTS];
        self.changed = false;
        for (slot, &pid) in pids.iter().enumerate() {
            self.known[slot] = pid == HOLE;
            if self.known[slot] {
                self.counts[slot * SLOT_PBAS..][..SLOT_PBAS].fill(0);
            }
        }
    }

    /// Read `page`, the one at `place`.
    pub(super) fn read(&mut self, place: Place, counts: &Counts<'_>) -> Result<()> {
        counts.read_into(&mut self.counts[blocks(place)])?;
        self.known[place.range()].fill(true);
        self.read[place.range()].fill(counts.lsn());
        self.lsn[place.range()].fill(Some(counts.lsn()));
        Ok(())
    }

    /// Add `pending` to the count of block `index`.
    ///
    /// Unless `force`, not if the page has it already: the fold may be a retry
    /// after a page was written, or after a restart. A fold that is driven by a
    /// lifecycle operation never retries, and its deltas can have the LSN the
    /// page already has.
    pub(super) fn apply(&mut self, index: usize, pending: Pending, force: bool) -> Result<()> {
        let slot = index / SLOT_PBAS;
        debug_assert!(self.known[slot]);
        if !force && self.read[slot] >= pending.last_lsn {
            return Ok(());
        }
        let count = &mut self.counts[index];
        // A block can be released twice, and the first time may have been folded
        // before: that is no reason to fail the checkpoint.
        let (new, skipped) = super::apply_delta_or_skip(*count, pending.delta)?;
        if skipped {
            super::note_decref_underflow_skip(pending.delta, pending.last_lsn, *count, "array");
        }
        *count = new;
        let lsn = self.lsn[slot].get_or_insert(0);
        *lsn = (*lsn).max(pending.last_lsn);
        self.changed = true;
        Ok(())
    }

    /// The pages for all known slots, `base` being the group's first one. None
    /// if nothing has changed.
    ///
    /// A page is kept even if all its counts are 0, for its LSN.
    pub(super) fn lay_out(
        &self,
        base: usize,
        pids: &[PageId; GROUP_SLOTS],
    ) -> Result<Vec<(Place, Page)>> {
        let mut pages = Vec::with_capacity(1);
        if !self.changed {
            return Ok(pages);
        }
        let mut codes = [0; GROUP_RUNS];
        codes_of(&self.counts[..], &mut codes);
        divide(pids, HOLE, &self.known, &mut |place, room| {
            let Some(lsn) = self.lsn[place.range()].iter().flatten().max() else {
                return Ok(true);
            };
            let codes = &codes[place.first * SLOT_RUNS..][..place.slots * SLOT_RUNS];
            let fits = size_of(codes) <= room;
            if fits {
                let counts = &self.counts[blocks(place)];
                pages.push((place, page_of(base + place.first, counts, codes, *lsn)));
            }
            Ok(fits)
        })?;
        Ok(pages)
    }
}
