//! Dividing one group of [`GROUP_LBAS`] LBAs into leaves, see [`crate::places`].

use super::*;
use crate::page::{PAGE_PAYLOAD_SIZE, Page};
use crate::paged::format::{GROUP_LBAS, GROUP_SLOTS, SLOT_LBAS, expect_leaf_at, leaf_read_into};
use crate::paged::leaf::{Encoder, Mapping};
use crate::places::{Place, divide};

fn lbas(place: Place) -> std::ops::Range<usize> {
    place.first * SLOT_LBAS..(place.first + place.slots) * SLOT_LBAS
}

/// A leaf to be written.
pub(super) struct NewLeaf {
    pub(super) place: Place,
    pub(super) mapped: u16,
    pub(super) payload: Box<[u8; PAGE_PAYLOAD_SIZE]>,
}

/// The mappings of the group being rewritten.
pub(super) struct Group {
    pub(super) mappings: Box<[Mapping; GROUP_LBAS]>,
    /// Slots whose mappings are in `mappings`, all others belong to leaves that
    /// stay as they are.
    known: [bool; GROUP_SLOTS],
    encoder: Encoder,
}

impl Default for Group {
    fn default() -> Self {
        Self {
            mappings: Box::new([Mapping::NONE; GROUP_LBAS]),
            known: [false; GROUP_SLOTS],
            encoder: Encoder::default(),
        }
    }
}

impl Group {
    /// Start with a group that has the leaves `pids`: nothing is known but the
    /// slots without a leaf.
    pub(super) fn reset(&mut self, pids: &[PageId; GROUP_SLOTS]) {
        for (slot, &pid) in pids.iter().enumerate() {
            self.known[slot] = pid == NULL_PAGE;
            if self.known[slot] {
                self.mappings[slot * SLOT_LBAS..][..SLOT_LBAS].fill(Mapping::NONE);
            }
        }
    }

    pub(super) fn knows(&self, slot: usize) -> bool {
        self.known[slot]
    }

    /// Read `page`, the leaf at `place`.
    pub(super) fn read(&mut self, place: Place, pid: PageId, page: &Page) -> Result<()> {
        expect_leaf_at(page, pid, &place.range())?;
        leaf_read_into(page, &mut self.mappings[lbas(place)])?;
        self.known[place.range()].fill(true);
        Ok(())
    }

    /// The leaves for all known slots that have mappings.
    pub(super) fn lay_out(&mut self, pids: &[PageId; GROUP_SLOTS]) -> Result<Vec<NewLeaf>> {
        let Self { mappings, known, encoder } = self;
        let mut leaves = Vec::with_capacity(1);
        divide(pids, NULL_PAGE, known, &mut |place, room| {
            let mappings = &mappings[lbas(place)];
            let mapped = mappings.iter().filter(|m| m.mapped).count() as u16;
            if mapped == 0 {
                return Ok(true);
            }
            let mut payload = Box::new([0; PAGE_PAYLOAD_SIZE]);
            if encoder.encode(mappings, &mut payload[..room]).is_some() {
                leaves.push(NewLeaf { place, mapped, payload });
                return Ok(true);
            }
            if place.slots == 1 {
                return Err(MetaDbError::Corruption(
                    "L2P leaf: PBAs or birth LSNs of 128 LBAs are 2^40 or more apart".into(),
                ));
            }
            Ok(false)
        })?;
        Ok(leaves)
    }
}
