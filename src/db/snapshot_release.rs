//! The refcount half of dropping a snapshot.
//!
//! With authoritative refcounts a mapping `(volume, lba, value)` counts once,
//! however many of the volume's head and snapshots hold it: overwriting or
//! deleting it while a snapshot holds it leaves the count alone (see
//! `any_snap_pins`). The snapshot that goes last has to give it up, so before
//! its pages are dropped every mapping only it still holds is decremented.
//!
//! That can be as many mappings as the volume has LBAs, so it runs in chunks of
//! LBAs, each one journal record. `SnapshotEntry::released_below` advances with
//! every chunk: below it the snapshot no longer pins anything, so an overwrite
//! there decrements by itself again. A crash leaves a half-released snapshot;
//! dropping it again continues where the last chunk ended.

use std::ops::Range;

use super::apply::rc_counts;
use super::chunked::StepTimes;
use super::l2p::acquire_l2p_read_view;
use super::*;
use crate::lifecycle_log::LifecycleOp;
use crate::paged::read_view::{PinView, ReadView};

/// Mappings given up since the last checkpoint above which the next one is not
/// left to the timer: their deltas wait in RAM for it.
const MAX_STAGED_DECREFS: usize = 4 << 20;

impl Db {
    /// Clones that still depend on volume `vol_ord`, which therefore cannot be
    /// dropped.
    pub fn clones_of_volume(&self, vol_ord: VolumeOrdinal) -> Vec<VolumeOrdinal> {
        self.clones_where(|v| *v.parent_vol_ord.read() == Some(vol_ord))
    }

    /// Clones that still depend on snapshot `id`, which with authoritative
    /// refcounts therefore cannot be dropped.
    pub fn clones_of_snapshot(&self, id: SnapshotId) -> Vec<VolumeOrdinal> {
        self.clones_where(|v| v.source_snapshot() == Some(id))
    }

    fn clones_where(&self, depends: impl Fn(&Volume) -> bool) -> Vec<VolumeOrdinal> {
        let mut clones: Vec<VolumeOrdinal> = self
            .volumes
            .read()
            .values()
            .filter(|v| depends(v))
            .map(|v| v.ord)
            .collect();
        clones.sort_unstable();
        clones
    }

    /// Give up every mapping only snapshot `id` still holds.
    pub(super) fn release_snapshot(&self, id: SnapshotId, on_freed: OnFreed) -> Result<()> {
        if !self.rc_authoritative_reclaim {
            return Ok(());
        }
        let Some(snapshot) = self.snapshots().into_iter().find(|s| s.id == id) else {
            return Ok(());
        };
        // A clone leaves what it inherited to be counted by its source. The
        // first step makes the snapshot unusable for new ones, so until then the
        // check is repeated under its gates.
        let refuse_if_cloned = || {
            let clones = self.clones_of_snapshot(id);
            if clones.is_empty() {
                return Ok(());
            }
            Err(MetaDbError::InvalidArgument(format!(
                "snapshot {id} still has clones (volume ordinals {clones:?}); drop them first",
            )))
        };
        refuse_if_cloned()?;
        let volume = self.volume(snapshot.vol_ord)?;
        let views = snapshot
            .l2p_shard_roots
            .iter()
            .map(|&root| ReadView::of_durable_root(root, &self.page_cache))
            .collect::<Result<Vec<_>>>()?;
        let next_mapped = |from: Lba| {
            let mut next: Option<Lba> = None;
            for view in &views {
                if let Some(leaf) = view.next_leaf_base(from)? {
                    next = Some(next.map_or(leaf, |lba| lba.min(leaf)));
                }
            }
            Ok(next)
        };
        let mut staged = 0;
        self.for_each_chunk(snapshot.released_below, Lba::MAX, next_mapped, |start, end| {
            // Reads the pages the step needs before that keeps anyone waiting.
            staged += self.mappings_only_in_snapshot(&volume, id, start..end)?.len();
            let op = LifecycleOp::ReleaseSnapshot { id, start, end };
            let due = || {
                refuse_if_cloned()?;
                let manifest = &self.manifest_state.lock().manifest;
                Ok(manifest.find_snapshot(id).is_some_and(|s| s.released_below < end))
            };
            let mut times = StepTimes::default();
            let mut freed = FreedMappings::new();
            let done = if self.l2p_buffer_enabled {
                let _one_at_a_time = self.snapshot_release_lock.lock();
                self.laned_range_op(&mut times, volume.ord, start..end, op, due, &mut freed)?
            } else {
                self.lifecycle_step(
                    &mut times,
                    || {
                        if !due()? {
                            return Ok(None);
                        }
                        let released = self.mappings_only_in_snapshot(&volume, id, start..end)?;
                        Ok(Some((op, released)))
                    },
                    |lsn, bfg, released| {
                        let shards = &self.refcount_shards;
                        stage_snapshot_release(shards, bfg, lsn, released, &mut freed)?;
                        let manifest = &mut self.manifest_state.lock().manifest;
                        manifest.release_snapshot_below(id, end)?;
                        self.recompute_snap_info(manifest, volume.ord);
                        Ok(())
                    },
                )?
            };
            on_freed(freed)?;
            if staged > MAX_STAGED_DECREFS {
                staged = 0;
                self.flush_with_gate(crate::metrics::FlushKind::Forced)?;
            }
            Ok(done)
        })?;
        Ok(())
    }

    fn mappings_only_in_snapshot(
        &self,
        volume: &Volume,
        id: SnapshotId,
        range: Range<Lba>,
    ) -> Result<Vec<L2pValue>> {
        let _pin = self.page_store.epoch().pin();
        let snapshots = self.snapshots();
        mappings_only_in_snapshot(volume, &snapshots, id, &self.page_cache, &range, |sid| {
            self.l2p_buffer_overlay(volume, sid, &OwnedRange::new(range.clone()))
        })
    }
}

/// The mappings of `range` that of all trees of the volume only snapshot `id`
/// has. `buffered(sid)` is what shard `sid` holds in front of its tree.
pub(in crate::db) fn mappings_only_in_snapshot(
    volume: &Volume,
    snapshots: &[SnapshotEntry],
    id: SnapshotId,
    page_cache: &Arc<PageCache>,
    range: &Range<Lba>,
    buffered: impl Fn(usize) -> HashMap<Lba, Option<L2pValue>>,
) -> Result<Vec<L2pValue>> {
    let pins = SnapInfo::of_volume(snapshots, volume.ord, volume.source_snapshot());
    let mut only_here = Vec::new();
    for (sid, shard) in volume.shards.iter().enumerate() {
        // Before the view, so an entry that folds meanwhile is in one of them.
        let buffered = buffered(sid);
        let (head, _active_read) = acquire_l2p_read_view(shard);
        let of_shard =
            shard_mappings_only_in_snapshot(&pins, id, sid, page_cache, range, head, &buffered)?;
        only_here.extend(of_shard);
    }
    Ok(only_here)
}

/// [`mappings_only_in_snapshot`] for L2P shard `sid`, whose tree is `head`.
pub(in crate::db) fn shard_mappings_only_in_snapshot(
    pins: &[SnapInfo],
    id: SnapshotId,
    sid: usize,
    page_cache: &Arc<PageCache>,
    range: &Range<Lba>,
    head: Arc<ReadView>,
    buffered: &HashMap<Lba, Option<L2pValue>>,
) -> Result<Vec<L2pValue>> {
    let view_of = |pin: &SnapInfo| ReadView::of_durable_root(pin.l2p_shard_roots[sid], page_cache);
    let snapshot = pins
        .iter()
        .find(|pin| pin.id == id)
        .ok_or_else(|| MetaDbError::Corruption(format!("release of unknown snapshot {id}")))?;
    let mut others = vec![PinView { view: head, from: 0 }];
    for pin in pins.iter().filter(|pin| pin.id != id) {
        others.push(PinView {
            view: Arc::new(view_of(pin)?),
            from: pin.released_below,
        });
    }
    let view = view_of(snapshot)?;
    let mut only_here = Vec::new();
    view.for_each_not_in(range, &others, |lba, value| {
        if !buffered.contains_key(&lba) && rc_counts(&value) {
            only_here.push(value);
        }
        Ok(())
    })?;
    // Where the buffer holds the head's mapping, its tree does not count.
    'buffered: for (&lba, current) in buffered {
        let Some(value) = view.get(lba)? else { continue };
        if *current == Some(value) || !rc_counts(&value) {
            continue;
        }
        for snapshot in &others[1..] {
            if snapshot.maps(lba, &value)? {
                continue 'buffered;
            }
        }
        only_here.push(value);
    }
    Ok(only_here)
}

/// Decrement the head block of every mapping in `released`.
pub(in crate::db) fn stage_snapshot_release(
    refcount_shards: &[Shard],
    bfg: crate::types::Bfg,
    lsn: Lsn,
    mut released: Vec<L2pValue>,
    freed: &mut FreedMappings,
) -> Result<()> {
    // Shard order: the lock order of every other stager.
    let shard_of = |value: &L2pValue| super::apply::shard_for_key(refcount_shards, value.head_pba());
    released.sort_unstable_by_key(shard_of);
    for value in released {
        let pba = value.head_pba();
        let (before, after) = refcount_shards[shard_of(&value)].rc.stage(bfg, pba, -1, lsn)?;
        if after == 0 && before > 0 {
            freed.push((pba, value));
        }
    }
    Ok(())
}
