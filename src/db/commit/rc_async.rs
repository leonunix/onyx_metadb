//! Refcount stages that finish after their commit returns (`rc-async`).
//!
//! Under `rc_authoritative_reclaim` every L2P install stages incref(new) +
//! decref(old) on the refcount lanes, and every commit claims all of them, so
//! a commit used to wait for the slowest of 16 RC lanes before returning. With
//! the switch on, a commit that carries no dedup op returns once its L2P work
//! is applied. Its RC slots were reserved before any L2P work ran, so LSN order
//! on every RC lane is unchanged; only the commit thread stops waiting.
//!
//! What the commit thread used to hold across those stages travels with them
//! instead ([`RcAsyncCommit`], shared by the commit's RC closures and dropped
//! by the last one): a BFG inflight share (the stages must land in this
//! commit's slot, which cannot go Syncing until they do) and an apply-gate
//! read share (every `apply_gate.write()` taker observes all of the commit or
//! none of it). PBAs a decref drives to zero reach the client through the
//! rc-freed sink instead of the outcome's `freed_pba(s)`.
//!
//! The tracker lists the LSNs whose stages are still outstanding. Refcount
//! readers and every path that stages refcount outside the RC lanes wait on it
//! for the LSNs below them, so neither can observe or interleave with a
//! half-applied commit that already returned.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use parking_lot::{Condvar, Mutex};

use crate::error::{MetaDbError, Result};
use crate::types::Lsn;

static RC_ASYNC_ENABLED: AtomicBool = AtomicBool::new(false);

pub fn rc_async_enabled() -> bool {
    RC_ASYNC_ENABLED.load(Ordering::Relaxed)
}

/// Flip the switch on a running engine (onyx IPC `metadb-rc-async`). A Db
/// picks it up only under `apply_gate.write()` — [`crate::Db::latch_rc_async_switch`]
/// or its next checkpoint — so no commit already in its apply phase sees it
/// change (see `RcAsyncTracker::latched`). A Db without an rc-freed sink keeps
/// the synchronous path regardless.
pub fn set_rc_async_enabled(enabled: bool) {
    RC_ASYNC_ENABLED.store(enabled, Ordering::Relaxed);
}

/// Per-Db counters — the switch's self-proof.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RcAsyncStats {
    pub enabled: bool,
    /// Commits that returned before their RC stages.
    pub commits: u64,
    /// Commits that had to stay synchronous while the switch was on (dedup
    /// ops, no sink, …).
    pub sync_fallbacks: u64,
    /// LSNs whose stages are still outstanding, now and at most.
    pub outstanding: u64,
    pub outstanding_max: u64,
    /// Commit return → last RC stage done.
    pub lag_us: u64,
    pub lag_max_us: u64,
    /// Freed PBAs handed to the rc-freed sink.
    pub freed_pbas: u64,
    /// Waits by refcount readers / out-of-lane stagers that found work
    /// outstanding, and their total time.
    pub waits: u64,
    pub wait_us: u64,
    /// Stages that failed (each one poisons the commit pipeline).
    pub failures: u64,
}

#[derive(Default)]
pub(crate) struct RcAsyncTracker {
    pending: Mutex<RcAsyncPending>,
    cv: Condvar,
    outstanding: AtomicUsize,
    /// The process switch as this Db last latched it, only ever under
    /// `apply_gate.write()`. An out-of-lane stager (`wait_lower_rc_async`)
    /// samples it after its dispatch, while every lower LSN is already holding
    /// the apply gate's read side until it returns; latching under the write
    /// side therefore cannot happen between that sample and a lower commit's
    /// own choice, so the two always agree.
    latched: AtomicBool,
    /// Per-Db override of the latched switch: 0 follow, 1 off, 2 on.
    forced: std::sync::atomic::AtomicU8,
    commits: AtomicU64,
    sync_fallbacks: AtomicU64,
    outstanding_max: AtomicU64,
    lag_us: AtomicU64,
    lag_max_us: AtomicU64,
    freed_pbas: AtomicU64,
    waits: AtomicU64,
    wait_us: AtomicU64,
    failures: AtomicU64,
}

#[derive(Default)]
struct RcAsyncPending {
    lsns: BTreeSet<Lsn>,
    error: Option<String>,
}

impl RcAsyncTracker {
    pub(crate) fn new(enabled: bool) -> Self {
        let tracker = Self::default();
        tracker.latched.store(enabled, Ordering::Relaxed);
        tracker
    }

    pub(crate) fn enabled(&self) -> bool {
        match self.forced.load(Ordering::Relaxed) {
            1 => false,
            2 => true,
            _ => self.latched.load(Ordering::Relaxed),
        }
    }

    /// Caller holds `apply_gate.write()` (see `latched`).
    pub(crate) fn latch(&self, enabled: bool) {
        self.latched.store(enabled, Ordering::Relaxed);
    }

    pub(crate) fn set_override(&self, mode: Option<bool>) {
        let v = match mode {
            None => 0,
            Some(false) => 1,
            Some(true) => 2,
        };
        self.forced.store(v, Ordering::Relaxed);
    }

    /// True while async stages may exist: the switch is on or some are still
    /// outstanding. Out-of-lane stagers that cannot afford a global-order wait
    /// on every call use this to skip it when the feature is idle.
    pub(crate) fn active(&self) -> bool {
        self.enabled() || self.outstanding.load(Ordering::SeqCst) > 0
    }

    pub(crate) fn note_sync_fallback(&self) {
        self.sync_fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn error(&self) -> Option<String> {
        self.pending.lock().error.clone()
    }

    fn fail(&self, msg: String) {
        self.failures.fetch_add(1, Ordering::Relaxed);
        let mut pending = self.pending.lock();
        if pending.error.is_none() {
            pending.error = Some(msg);
        }
    }

    fn register(&self, lsn: Lsn) {
        let mut pending = self.pending.lock();
        pending.lsns.insert(lsn);
        let now = pending.lsns.len() as u64;
        self.outstanding.store(pending.lsns.len(), Ordering::SeqCst);
        drop(pending);
        self.commits.fetch_add(1, Ordering::Relaxed);
        self.outstanding_max.fetch_max(now, Ordering::Relaxed);
    }

    fn finish(&self, lsn: Lsn, lag: std::time::Duration) {
        let lag_us = lag.as_micros().min(u128::from(u64::MAX)) as u64;
        self.lag_us.fetch_add(lag_us, Ordering::Relaxed);
        self.lag_max_us.fetch_max(lag_us, Ordering::Relaxed);
        let mut pending = self.pending.lock();
        pending.lsns.remove(&lsn);
        self.outstanding.store(pending.lsns.len(), Ordering::SeqCst);
        self.cv.notify_all();
    }

    /// Block until the stages of every commit registered before the call are
    /// done — which includes every commit that has returned, whatever its
    /// place relative to the contiguous `last_applied_lsn` (commits finish out
    /// of order, so a returned one can sit above that watermark). Bounded: it
    /// waits for a snapshot, plus any lower LSN registered meanwhile (those are
    /// already inside their apply). Errors once any stage failed.
    pub(crate) fn wait_registered(&self) -> Result<()> {
        if self.outstanding.load(Ordering::SeqCst) == 0 {
            return self.check();
        }
        let started = Instant::now();
        let mut pending = self.pending.lock();
        let Some(target) = pending.lsns.last().copied() else {
            drop(pending);
            return self.check();
        };
        while pending.lsns.first().is_some_and(|first| *first <= target) {
            self.cv.wait(&mut pending);
        }
        let error = pending.error.clone();
        drop(pending);
        self.waits.fetch_add(1, Ordering::Relaxed);
        self.wait_us
            .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
        match error {
            Some(msg) => Err(rc_async_error(&msg)),
            None => Ok(()),
        }
    }

    /// Block until every async stage of an LSN `<= lsn` is done. Callers pass
    /// an LSN at or below the contiguous `last_applied_lsn` after waiting for
    /// it (so every async commit among them is registered). Errors once any
    /// stage failed.
    pub(crate) fn wait_through(&self, lsn: Lsn) -> Result<()> {
        if self.outstanding.load(Ordering::SeqCst) == 0 {
            return self.check();
        }
        let started = Instant::now();
        let mut pending = self.pending.lock();
        let mut waited = false;
        while pending.lsns.first().is_some_and(|first| *first <= lsn) {
            waited = true;
            self.cv.wait(&mut pending);
        }
        let error = pending.error.clone();
        drop(pending);
        if waited {
            self.waits.fetch_add(1, Ordering::Relaxed);
            self.wait_us
                .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
        }
        match error {
            Some(msg) => Err(rc_async_error(&msg)),
            None => Ok(()),
        }
    }

    /// Block until nothing is outstanding (lane drain, shutdown).
    pub(crate) fn wait_all(&self) {
        let mut pending = self.pending.lock();
        while !pending.lsns.is_empty() {
            self.cv.wait(&mut pending);
        }
    }

    fn check(&self) -> Result<()> {
        if self.failures.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        match self.error() {
            Some(msg) => Err(rc_async_error(&msg)),
            None => Ok(()),
        }
    }

    pub(crate) fn stats(&self) -> RcAsyncStats {
        RcAsyncStats {
            enabled: self.enabled(),
            commits: self.commits.load(Ordering::Relaxed),
            sync_fallbacks: self.sync_fallbacks.load(Ordering::Relaxed),
            outstanding: self.outstanding.load(Ordering::SeqCst) as u64,
            outstanding_max: self.outstanding_max.load(Ordering::Relaxed),
            lag_us: self.lag_us.load(Ordering::Relaxed),
            lag_max_us: self.lag_max_us.load(Ordering::Relaxed),
            freed_pbas: self.freed_pbas.load(Ordering::Relaxed),
            waits: self.waits.load(Ordering::Relaxed),
            wait_us: self.wait_us.load(Ordering::Relaxed),
            failures: self.failures.load(Ordering::Relaxed),
        }
    }
}

fn rc_async_error(msg: &str) -> MetaDbError {
    MetaDbError::Corruption(format!("async refcount stage failed: {msg}"))
}

/// One returned commit whose RC stages are still running. Shared by those
/// stages; the last one to finish drops it, which releases the BFG slot and
/// the apply gate and wakes the tracker's waiters.
pub(super) struct RcAsyncCommit {
    tracker: Arc<RcAsyncTracker>,
    lsn: Lsn,
    returned_at: Instant,
    _bfg: crate::bfg::BfgInflightShare,
    _gate: crate::apply_gate::SharedReadGuard,
}

impl RcAsyncCommit {
    pub(super) fn register(
        tracker: Arc<RcAsyncTracker>,
        lsn: Lsn,
        bfg: crate::bfg::BfgInflightShare,
        gate: crate::apply_gate::SharedReadGuard,
    ) -> Arc<Self> {
        tracker.register(lsn);
        Arc::new(Self {
            tracker,
            lsn,
            returned_at: Instant::now(),
            _bfg: bfg,
            _gate: gate,
        })
    }
}

impl Drop for RcAsyncCommit {
    fn drop(&mut self) {
        self.tracker.finish(self.lsn, self.returned_at.elapsed());
    }
}

/// One RC lane's share of an [`RcAsyncCommit`]. Dropped without `complete`
/// (the closure never ran, or it failed) it poisons the commit pipeline: the
/// commit already returned success, so a lost stage cannot be reported any
/// other way.
pub(super) struct RcAsyncTask {
    commit: Arc<RcAsyncCommit>,
    poisoned: Arc<AtomicBool>,
    done: bool,
}

impl RcAsyncTask {
    pub(super) fn new(commit: Arc<RcAsyncCommit>, poisoned: Arc<AtomicBool>) -> Self {
        Self {
            commit,
            poisoned,
            done: false,
        }
    }

    pub(super) fn note_freed(&self, count: usize) {
        self.commit
            .tracker
            .freed_pbas
            .fetch_add(count as u64, Ordering::Relaxed);
    }

    pub(super) fn complete(mut self) {
        self.done = true;
    }

    pub(super) fn fail(mut self, err: &MetaDbError) {
        self.record_failure(err.to_string());
        self.done = true;
    }

    fn record_failure(&self, msg: String) {
        self.commit
            .tracker
            .fail(format!("LSN {}: {msg}", self.commit.lsn));
        self.poisoned.store(true, Ordering::Release);
    }
}

impl Drop for RcAsyncTask {
    fn drop(&mut self) {
        if !self.done {
            self.record_failure("refcount lane dropped the stage before running it".into());
        }
    }
}
