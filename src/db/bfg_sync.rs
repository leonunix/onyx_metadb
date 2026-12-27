//! BFG sync thread.
//!
//! `BfgSyncThread` is the worker driven by [`super::bfg_quiesce::BfgQuiesceThread`].
//! Each cycle persists one Syncing BFG by invoking the `sync_work`
//! callback (the body of [`crate::db::Db::run_sync_cycle`]) which:
//!
//! 1. Drains the syncing slot of every L2P shard into the tree
//!    (`L2pBuffer::take_syncing_slot(bfg)`) — the slot is frozen by
//!    quiesce so no commit can insert into it.
//! 2. Performs the refcount + dead-list checkpoint (per-shard
//!    `begin_checkpoint`).
//! 3. Page IO + WAL fsync barrier.
//! 4. Manifest commit (briefly holds `apply_gate.write`).
//!
//! After a successful callback the worker calls
//! [`BfgStateMachine::mark_synced`] to advance `checkpoint_bfg` and
//! wake any [`BfgStateMachine::wait_until_synced`] waiters (in
//! particular `flush_with_gate`'s threaded path).
//!
//! Concurrency:
//! - Single worker thread, parked on a `Condvar`. A wake from
//!   `BfgQuiesceThread` (or shutdown) is the only event the worker
//!   responds to.
//! - The wake is **edge-triggered + level-checked**: every wake-up the
//!   worker re-reads `bfg.snapshot().syncing_bfg` to find work, so a
//!   stale notification (no Syncing BFG) is a cheap no-op.
//! - `Drop` issues a shutdown signal and joins the worker.
//!
//! This module also owns [`compact_drain_into_tree`], the per-shard
//! buffer → tree fold helper that both the `BfgSyncThread`'s
//! per-slot drain and the inline
//! [`crate::db::Db::force_compact_l2p_buffers`] path share.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};

use parking_lot::{Condvar, Mutex};

use crate::bfg::BfgStateMachine;
use crate::error::Result;
use crate::metrics::MetaMetrics;
use crate::paged::format::GROUP_SHIFT;
use crate::types::Bfg;

/// Fold work for one group of LBAs (see [`GROUP_SHIFT`]), prepared off-lock by
/// [`build_drain_plan`]: what [`apply_drain_ops`] hands to
/// `apply_group_deferred_finish`, which writes each leaf once.
pub(crate) struct GroupDrainOp {
    /// Ascending; `None` is a tombstone.
    entries: Vec<(u64, Option<crate::paged::L2pValue>)>,
    /// The highest of the entries, so that a replay of any of them is
    /// suppressed by `page.generation >= lsn`.
    lsn: crate::types::Lsn,
}

impl GroupDrainOp {
    pub(crate) fn entry_count(&self) -> usize {
        self.entries.len()
    }
}

/// The fold plan of `draining`, in LBA order. Pure CPU on the caller's
/// snapshot — callers fold under `tree.write()`, so doing the grouping here
/// keeps that allocation churn outside the lock hold.
pub(crate) fn build_drain_plan(
    draining: &HashMap<u64, super::l2p_buffer::BufferEntry>,
) -> Vec<GroupDrainOp> {
    let mut entries: Vec<_> = draining.iter().collect();
    entries.sort_unstable_by_key(|&(&lba, _)| lba);
    entries
        .chunk_by(|a, b| a.0 >> GROUP_SHIFT == b.0 >> GROUP_SHIFT)
        .map(|group| GroupDrainOp {
            entries: group
                .iter()
                .map(|&(&lba, entry)| (lba, (!entry.tombstone).then_some(entry.value)))
                .collect(),
            lsn: group.iter().map(|(_, entry)| entry.lsn).max().unwrap_or(0),
        })
        .collect()
}

/// Apply a (sub)slice of a [`build_drain_plan`] plan into `tree`.
/// Ends with `finish_batch_apply`, so every chunk leaves the tree + read
/// overlay in a consistent state.
pub(crate) fn apply_drain_ops(
    tree: &mut crate::paged::PagedL2p,
    ops: &[GroupDrainOp],
    bfg: Bfg,
    snapshot_wms: Vec<crate::types::Lsn>,
    clone_cow_pinners: Vec<crate::types::Lsn>,
) -> Result<()> {
    // Buffer-drain COW stages page-rc deltas into this sync cycle's BFG slot,
    // so the page-rc fold `begin_checkpoint(bfg)` captures them on the same
    // boundary as the L2P + PBA-rc folds.
    tree.set_current_bfg(bfg);
    // Buffered writes only COW pages here, while the syncing slot is folded.
    // Use the volume's live snapshot watermarks so page-death classification
    // matches the dead-list drain and can be replayed from durable metadata.
    tree.set_snapshot_wms(snapshot_wms);
    // Clone-private pinners: branch point, the clone's own snapshots, and
    // descendant branch points. Keep these separate from `snapshot_wms`; the
    // dead-list drain must classify by the clone's own snapshots only.
    tree.set_clone_cow_pinners(clone_cow_pinners);
    for op in ops {
        tree.apply_group_deferred_finish(&op.entries, op.lsn)?;
    }
    tree.finish_batch_apply()?;
    Ok(())
}

/// Apply every `draining` entry into `tree` in one shot.
///
/// Used by the "merge every slot" inline drain
/// (`force_compact_l2p_buffers`), whose callers run quiesced (no
/// tree-lock contention to bound). The per-BFG syncing-slot drain
/// instead builds the plan off-lock and folds it in bounded chunks —
/// see `Db::drain_one_syncing_shard`.
pub(crate) fn compact_drain_into_tree(
    tree: &mut crate::paged::PagedL2p,
    draining: &HashMap<u64, super::l2p_buffer::BufferEntry>,
    bfg: Bfg,
    snapshot_wms: Vec<crate::types::Lsn>,
    clone_cow_pinners: Vec<crate::types::Lsn>,
) -> Result<()> {
    if draining.is_empty() {
        return Ok(());
    }
    apply_drain_ops(
        tree,
        &build_drain_plan(draining),
        bfg,
        snapshot_wms,
        clone_cow_pinners,
    )
}

/// Callback that performs the actual per-BFG sync work for one cycle.
///
/// Returns `Ok(())` on success; the worker calls
/// [`BfgStateMachine::mark_synced`] after a successful invocation.
/// `Err` is logged and the BFG is left in Syncing state so a subsequent
/// notify can retry (a degraded mode used for transient IO errors).
pub type SyncWorkFn = Arc<dyn Fn(Bfg) -> Result<()> + Send + Sync>;

/// Notifier shared between the quiesce side (producer of wake-ups) and
/// the sync worker (consumer). Edge-triggered with a level recheck
/// inside the worker loop.
pub struct SyncNotifier {
    wake: Mutex<bool>,
    cv: Condvar,
}

impl SyncNotifier {
    pub fn new() -> Self {
        Self {
            wake: Mutex::new(false),
            cv: Condvar::new(),
        }
    }

    /// Wake the sync worker. Multiple notifies between two wake-ups
    /// collapse into one.
    pub fn notify(&self) {
        let mut wake = self.wake.lock();
        *wake = true;
        self.cv.notify_one();
    }

    fn wait(&self) {
        let mut wake = self.wake.lock();
        while !*wake {
            self.cv.wait(&mut wake);
        }
        *wake = false;
    }

    fn wake_all_for_shutdown(&self) {
        let mut wake = self.wake.lock();
        *wake = true;
        self.cv.notify_all();
    }

    #[cfg(test)]
    pub(crate) fn has_pending_wake(&self) -> bool {
        *self.wake.lock()
    }
}

impl Default for SyncNotifier {
    fn default() -> Self {
        Self::new()
    }
}

pub struct BfgSyncThread {
    inner: Arc<Inner>,
    handle: Option<JoinHandle<()>>,
}

struct Inner {
    state: Arc<BfgStateMachine>,
    notifier: Arc<SyncNotifier>,
    sync_work: SyncWorkFn,
    shutdown: AtomicBool,
    #[allow(dead_code)]
    metrics: Arc<MetaMetrics>,
}

impl BfgSyncThread {
    /// Spawn the sync worker.
    ///
    /// `sync_work` is invoked by the worker thread once per notification
    /// (when a Syncing BFG is present). It must:
    ///
    /// - drain the L2P shards for the given BFG into the trees,
    /// - perform refcount checkpoint + page IO + WAL fsync,
    /// - briefly hold `apply_gate.write()` to commit the manifest
    ///   (updating both `checkpoint_lsn` and `checkpoint_bfg`),
    ///
    /// after which this worker calls
    /// [`BfgStateMachine::mark_synced`] to advance the in-memory
    /// `checkpoint_bfg` and notify ring-full / `wait_until_synced`
    /// waiters.
    pub fn start(
        state: Arc<BfgStateMachine>,
        notifier: Arc<SyncNotifier>,
        sync_work: SyncWorkFn,
        metrics: Arc<MetaMetrics>,
    ) -> Self {
        let inner = Arc::new(Inner {
            state,
            notifier,
            sync_work,
            shutdown: AtomicBool::new(false),
            metrics,
        });
        let worker = Arc::clone(&inner);
        let handle = thread::Builder::new()
            .name("metadb-bfg-sync".into())
            .spawn(move || run_worker(worker))
            .expect("metadb: failed to spawn bfg sync worker");
        Self {
            inner,
            handle: Some(handle),
        }
    }

    pub fn notifier(&self) -> Arc<SyncNotifier> {
        self.inner.notifier.clone()
    }

    pub fn stop(&mut self) {
        if self.inner.shutdown.swap(true, Ordering::Release) {
            // Already stopped.
            return;
        }
        self.inner.notifier.wake_all_for_shutdown();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for BfgSyncThread {
    fn drop(&mut self) {
        self.stop();
    }
}

fn run_worker(inner: Arc<Inner>) {
    // Pin to the dedicated BfgSync CPU set (`l2p_compactor_cpus`). This
    // is the heavy drain+checkpoint worker; without pinning the kernel
    // co-locates it on the hot front-end / apply-lane CPUs and its
    // `write_dirty_pages` work steals cycles from the commit path. In
    // the threads-off model this work ran on the (pinned)
    // metadb-checkpoint thread, so binding here restores that placement.
    crate::affinity::bind_current(crate::affinity::ThreadRole::BfgSync, 0);
    while !inner.shutdown.load(Ordering::Acquire) {
        inner.notifier.wait();
        if inner.shutdown.load(Ordering::Acquire) {
            break;
        }
        // Once a cycle has poisoned the subsystem, never re-run sync_work on
        // the stuck Syncing slot. Retrying could publish metadata from a failed
        // snapshot that the caller already treated as rolled back.
        if inner.state.is_aborted() {
            continue;
        }
        // Level check: is there actually a Syncing BFG to process?
        let Some(bfg) = inner.state.snapshot().syncing_bfg else {
            continue;
        };
        match (inner.sync_work)(bfg) {
            Ok(()) => {
                // Before the waiters wake up, so they see the finished cycle.
                inner.metrics.record_checkpoint_sync_phase(
                    bfg,
                    crate::metrics::FlushKind::Forced,
                    crate::metrics::CheckpointSyncPhase::Idle,
                    None,
                );
                inner.state.mark_synced(bfg);
                // Pipeline mode: the quiesce worker does not block-promote, so
                // the sync worker pulls the next frozen generation itself and
                // self-notifies to fold it back-to-back. Legacy mode leaves
                // promotion to the quiesce worker's blocking `promote_to_syncing`.
                if inner.state.pipeline_enabled() && inner.state.try_promote_next().is_some() {
                    inner.notifier.notify();
                }
            }
            Err(err) => {
                tracing::error!(error = %err, bfg, "metadb: BfgSyncThread cycle failed; BFG stays Syncing (sync subsystem poisoned; restart required)");
                // Do NOT advance checkpoint_bfg and do NOT retry. `sync_work`
                // (the run_sync_cycle wrapper) already called `poison_sync`,
                // which aborted the state machine so parked waiters get a
                // restart-required error; the `is_aborted` guard above stops
                // any further re-drive of this slot.
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    fn noop_metrics() -> Arc<MetaMetrics> {
        Arc::new(MetaMetrics::new())
    }

    #[test]
    fn wakes_and_processes_syncing_bfg() {
        let state = Arc::new(BfgStateMachine::new(0));
        let notifier = Arc::new(SyncNotifier::new());
        let processed = Arc::new(AtomicU64::new(0));
        let processed_clone = Arc::clone(&processed);
        let work: SyncWorkFn = Arc::new(move |bfg| {
            processed_clone.store(bfg, Ordering::Release);
            Ok(())
        });
        let mut sync = BfgSyncThread::start(
            Arc::clone(&state),
            Arc::clone(&notifier),
            work,
            noop_metrics(),
        );
        // Set up a Syncing BFG.
        let q = state.roll_to_quiescing();
        state.promote_to_syncing(q);
        notifier.notify();
        // Wait for worker.
        for _ in 0..100 {
            if state.checkpoint_bfg() == q {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(state.checkpoint_bfg(), q);
        assert_eq!(processed.load(Ordering::Acquire), q);
        sync.stop();
    }

    #[test]
    fn spurious_notify_with_no_syncing_bfg_is_noop() {
        let state = Arc::new(BfgStateMachine::new(0));
        let notifier = Arc::new(SyncNotifier::new());
        let calls = Arc::new(AtomicU64::new(0));
        let calls_clone = Arc::clone(&calls);
        let work: SyncWorkFn = Arc::new(move |_bfg| {
            calls_clone.fetch_add(1, Ordering::AcqRel);
            Ok(())
        });
        let mut sync = BfgSyncThread::start(
            Arc::clone(&state),
            Arc::clone(&notifier),
            work,
            noop_metrics(),
        );
        // No syncing_bfg, just notify.
        notifier.notify();
        thread::sleep(Duration::from_millis(30));
        assert_eq!(calls.load(Ordering::Acquire), 0);
        assert_eq!(state.checkpoint_bfg(), 0);
        sync.stop();
    }

    #[test]
    fn failed_sync_leaves_bfg_in_syncing_state() {
        let state = Arc::new(BfgStateMachine::new(0));
        let notifier = Arc::new(SyncNotifier::new());
        let work: SyncWorkFn = Arc::new(|_bfg| {
            Err(crate::error::MetaDbError::Corruption(
                "test-induced failure".into(),
            ))
        });
        let mut sync = BfgSyncThread::start(
            Arc::clone(&state),
            Arc::clone(&notifier),
            work,
            noop_metrics(),
        );
        let q = state.roll_to_quiescing();
        state.promote_to_syncing(q);
        notifier.notify();
        thread::sleep(Duration::from_millis(40));
        // checkpoint_bfg did NOT advance because mark_synced was not called.
        assert_eq!(state.checkpoint_bfg(), 0);
        // syncing_bfg is still set so a retry can pick it up.
        assert_eq!(state.snapshot().syncing_bfg, Some(q));
        sync.stop();
    }

    #[test]
    fn stop_joins_worker_cleanly() {
        let state = Arc::new(BfgStateMachine::new(0));
        let notifier = Arc::new(SyncNotifier::new());
        let work: SyncWorkFn = Arc::new(|_| Ok(()));
        let mut sync = BfgSyncThread::start(
            Arc::clone(&state),
            Arc::clone(&notifier),
            work,
            noop_metrics(),
        );
        sync.stop();
        // Calling stop a second time is a no-op (idempotent).
        sync.stop();
    }

    #[test]
    fn multiple_bfg_cycles_advance_checkpoint() {
        let state = Arc::new(BfgStateMachine::new(0));
        let notifier = Arc::new(SyncNotifier::new());
        let work: SyncWorkFn = Arc::new(|_| Ok(()));
        let mut sync = BfgSyncThread::start(
            Arc::clone(&state),
            Arc::clone(&notifier),
            work,
            noop_metrics(),
        );
        for expected_cp in 1..=5u64 {
            let q = state.roll_to_quiescing();
            state.promote_to_syncing(q);
            notifier.notify();
            for _ in 0..100 {
                if state.checkpoint_bfg() == expected_cp {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(state.checkpoint_bfg(), expected_cp);
        }
        sync.stop();
    }
}
