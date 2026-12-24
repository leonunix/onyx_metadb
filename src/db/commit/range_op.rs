//! Lifecycle work on a range of LBAs that takes its place among the commits
//! instead of stopping them all. Each L2P shard works out its share on its
//! apply lane, where it sees exactly what the commits with lower LSNs left,
//! and the refcount lanes take the result in the same order.
//!
//! For volumes behind the L2P buffer. [`Db::lifecycle_step`] does it for the
//! others, under every write gate.

use std::ops::Range;

use super::*;
use crate::db::chunked::{StepDone, StepTimes};
use crate::db::l2p::{acquire_l2p_read_view, l2p_buffer_overlay, l2p_shards_for_range};
use crate::lifecycle_log::LifecycleOp;
use crate::types::Bfg;

/// How long a step may keep an apply lane from the commits behind it.
const LANE_BUDGET: std::time::Duration = std::time::Duration::from_millis(20);

/// What a shard needs for its share of an op.
struct RangeOp {
    op: LifecycleOp,
    range: Range<Lba>,
    volume: Arc<Volume>,
    /// The volume's snapshots as the commits before this op knew them.
    snapshots: Vec<SnapInfo>,
    page_cache: Arc<PageCache>,
    page_store: Arc<PageStore>,
    lsn: Lsn,
    bfg: Bfg,
    rc_authoritative: bool,
}

impl RangeOp {
    /// Do the share of shard `sid`, on its lane, and return the mappings that
    /// no longer count.
    fn apply(&self, sid: usize) -> Result<Vec<L2pValue>> {
        let shard = &self.volume.shards[sid];
        let _pin = self.page_store.epoch().pin();
        // Before the view, so an entry that folds meanwhile is in one of them.
        let range = OwnedRange::new(self.range.clone());
        let buffered = l2p_buffer_overlay(&self.volume, sid, &range, self.bfg);
        let (head, _active_read) = acquire_l2p_read_view(shard);
        match self.op {
            LifecycleOp::Discard { .. } => {
                let mut mapped = Vec::new();
                head.for_each_range(range, |lba, value| {
                    if !buffered.contains_key(&lba) {
                        mapped.push((lba, value));
                    }
                    Ok(())
                })?;
                let buffered = buffered.into_iter();
                mapped.extend(buffered.filter_map(|(lba, value)| Some((lba, value?))));
                let pinned = if self.rc_authoritative {
                    let snapshots = &self.snapshots;
                    super::apply::shard_snapshot_pins(&self.page_cache, snapshots, sid, &mapped)?
                } else {
                    vec![true; mapped.len()]
                };
                // Not to the tree: a cycle that has not sampled an older BFG yet
                // captures whatever is there, so the deletion could reach that
                // BFG's manifest without its decrefs, and a crash after it would
                // leak the blocks. In one slot, one manifest publishes both.
                let tombstones: Vec<_> = mapped.iter().map(|&(lba, _)| (lba, None)).collect();
                shard.l2p_buffer.apply_batch_at_bfg(self.bfg, &tombstones, self.lsn);
                Ok(mapped
                    .into_iter()
                    .zip(pinned)
                    .filter(|((_, value), pinned)| !pinned && super::apply::rc_counts(value))
                    .map(|((_, value), _)| value)
                    .collect())
            }
            LifecycleOp::ReleaseSnapshot { id, .. } => {
                crate::db::snapshot_release::shard_mappings_only_in_snapshot(
                    &self.snapshots,
                    id,
                    sid,
                    &self.page_cache,
                    &self.range,
                    head,
                    &buffered,
                )
            }
            _ => unreachable!("not an op on a range: {:?}", self.op),
        }
    }
}

impl Db {
    /// Journal `op`, a `Discard` or `ReleaseSnapshot` of `range` of volume
    /// `vol_ord`, and apply it. `due` looks once more, with lifecycle ops that
    /// take the drop gate kept out, whether it is to be done; `None` if not.
    /// `freed` gets the blocks nothing refers to any more.
    ///
    /// Crash safety is that of [`Self::lifecycle_step`]: all effects are in the
    /// BFG the record belongs to.
    pub(in crate::db) fn laned_range_op(
        &self,
        times: &mut StepTimes,
        vol_ord: VolumeOrdinal,
        range: Range<Lba>,
        op: LifecycleOp,
        due: impl FnOnce() -> Result<bool>,
        freed: &mut FreedMappings,
    ) -> Result<Option<StepDone>> {
        let mut mark = std::time::Instant::now();
        let mut lap = |into: &mut std::time::Duration| {
            let now = std::time::Instant::now();
            *into = now - std::mem::replace(&mut mark, now);
        };
        let _drop_guard = self.drop_gate.read();
        let _unlogged_commit_guard = self.unlogged_commit_gate.read();
        lap(&mut times.drop_gate_wait);
        if !due()? {
            return Ok(None);
        }
        let released = match op {
            LifecycleOp::ReleaseSnapshot { id, .. } => Some(id),
            _ => None,
        };
        let volume = self.volume(vol_ord)?;
        let sids = l2p_shards_for_range(&volume.shards, &OwnedRange::new(range.clone()));
        let rc_shards = if self.rc_authoritative_reclaim {
            self.refcount_shards.as_slice()
        } else {
            &[]
        };
        let l2p_lanes = sids.iter().map(|&sid| DispatchLaneKey::L2p(vol_ord, sid));
        let rc_lanes = (0..rc_shards.len()).map(DispatchLaneKey::Refcount);
        let footprint = DispatchFootprint {
            global: false,
            lanes: l2p_lanes.chain(rc_lanes).collect(),
        };
        let bfg_guard = self.bfg.enter();
        let bfg = bfg_guard.bfg();
        lap(&mut times.plan);
        let slot = self.append_and_reserve(&op, bfg, Some(footprint))?;
        lap(&mut times.journal);
        let lsn = slot.lsn();
        bfg_guard.record_lsn(lsn);
        self.faults.inject(FaultPoint::CommitPostWalBeforeApply)?;
        self.mark_wal_durable_and_wait_for_dispatch(lsn)?;
        let apply_guard = self.acquire_commit_apply_gate(lsn);
        let active_apply = self.enter_active_apply(lsn);
        lap(&mut times.turn_wait);

        let enqueued = std::time::Instant::now();
        let mut rc_slots = Vec::with_capacity(rc_shards.len());
        for shard in rc_shards {
            rc_slots.push(shard.apply_lane.enqueue_reserved(lsn));
        }
        let work = Arc::new(RangeOp {
            op,
            range: range.clone(),
            volume: volume.clone(),
            snapshots: self.snap_info_for_vol(vol_ord),
            page_cache: self.page_cache.clone(),
            page_store: self.page_store.clone(),
            lsn,
            bfg,
            rc_authoritative: self.rc_authoritative_reclaim,
        });
        let mut shares = Vec::with_capacity(sids.len());
        for sid in sids {
            let work = work.clone();
            let (task, share) = self.lane_task("L2P", sid, lsn, move || work.apply(sid));
            volume.shards[sid].apply_lane.enqueue_ready(lsn, task);
            shares.push(share);
        }
        if let Some(id) = released {
            // What the commits behind this op give up below `range.end`, they
            // give up for good.
            self.unpin_below(vol_ord, id, range.end);
        }
        self.complete_retained_dispatch(lsn);

        let mut rc_buckets: Vec<Vec<RcApplyAction>> = vec![Vec::new(); rc_shards.len()];
        for share in shares {
            for value in self.lane_result(share)? {
                let pba = value.head_pba();
                rc_buckets[shard_for_key(&self.refcount_shards, pba)].push(RcApplyAction {
                    op_idx: 0,
                    pba,
                    delta: -1,
                    standalone_refcount: false,
                    remap_freed_candidate: true,
                    range_op: true,
                    freed_value: value,
                });
            }
        }
        let budget_used = enqueued.elapsed().div_duration_f64(LANE_BUDGET);
        let mut rc_results = Vec::with_capacity(rc_slots.len());
        for (sid, (mut slot, actions)) in rc_slots.into_iter().zip(rc_buckets).enumerate() {
            let rc = rc_shards[sid].rc.clone();
            let metrics = self.metrics.clone();
            let (task, result) = self.lane_task("refcount", sid, lsn, move || {
                Self::apply_refcount_bucket_to_tree(rc, metrics, actions, lsn, bfg)
            });
            slot.set(task);
            slot.release();
            rc_results.push(result);
        }
        for result in rc_results {
            freed.extend(self.lane_result(result)?.freed_values);
        }
        lap(&mut times.apply);
        self.faults.inject(FaultPoint::CommitPostApplyBeforeLsnBump)?;
        slot.finish()?;
        drop(active_apply);
        // A sync cycle waits for the gate's readers while it holds the manifest.
        drop(apply_guard);
        if let Some(id) = released {
            // In time for the manifest that covers the record: it waits for
            // `bfg_guard`. One before it may have this too, see the replay.
            let manifest = &mut self.manifest_state.lock().manifest;
            manifest.release_snapshot_below(id, range.end)?;
        }
        Ok(Some(StepDone { lsn, budget_used }))
    }

    /// Work for lane `sid` and where its result arrives. Like every apply it
    /// does not start once the commit pipeline is poisoned, and poisons it if it
    /// fails.
    fn lane_task<T: Send + 'static>(
        &self,
        lane: &'static str,
        sid: usize,
        lsn: Lsn,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> (ApplyWork, crossbeam_channel::Receiver<Result<T>>) {
        let poisoned = self.commit_poisoned.clone();
        let (tx, rx) = crossbeam_channel::bounded(1);
        let task = Box::new(move || {
            let result = if poisoned.load(std::sync::atomic::Ordering::Acquire) {
                Err(MetaDbError::Corruption(format!(
                    "commit pipeline poisoned before {lane} lane {sid} applied LSN {lsn}"
                )))
            } else {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).unwrap_or_else(|_| {
                    Err(MetaDbError::Corruption(format!(
                        "persistent {lane} lane {sid} panicked while applying LSN {lsn}"
                    )))
                })
            };
            if result.is_err() {
                poisoned.store(true, std::sync::atomic::Ordering::Release);
            }
            let _ = tx.send(result);
        });
        (task, rx)
    }

    /// Wait for a [`Self::lane_task`]. An error poisons the pipeline before the
    /// caller gives up its lane slots to the commits behind it.
    fn lane_result<T>(&self, result: crossbeam_channel::Receiver<Result<T>>) -> Result<T> {
        let lost = |_| Err(MetaDbError::Corruption("an apply lane lost its task".into()));
        let result = result.recv().unwrap_or_else(lost);
        if let Err(err) = &result {
            self.poison_commit_waiters(err);
        }
        result
    }
}
