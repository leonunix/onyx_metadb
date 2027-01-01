//! Background per-clone page-livelist condense (BFG).
//!
//! Under clone-overwrite churn each overwrite of a clone-private L2P page
//! emits an ALLOC then later a FREE, so the on-disk livelist chain grows
//! unboundedly; [`crate::livelist::live_allocs`] only cancels matched pairs
//! at READ time. This worker rewrites a clone's whole persisted chain down
//! to ONE segment holding only the surviving live-ALLOC set, bounding chain
//! growth. It changes NO free decision — page-rc stays authoritative and the
//! livelist is SHADOW through — so verify's `check_clone_livelist`
//! equality still holds after a condense.
//!
//! ## Why a dedicated worker
//!
//! [`crate::db::async_reclaim`] is the obvious host, but it is gated behind
//! `Config::async_reclaim_enabled`, which is default-OFF and on the
//! "do not re-enable" list. Condense must run independently of that knob, so
//! it owns its own thread + condvar, mirroring the async-reclaim lifecycle
//! (`start` / `notify` / `stop` / `Drop`) and gated by its own
//! `Config::livelist_condense_min_segments`.
//!
//! ## Who writes the manifest
//!
//! Not the worker: it points the manifest in memory at the new segment, and the next
//! checkpoint publishes that. Only a checkpoint knows which pages are taken but named
//! by no manifest, and has the saved free list count them as free. Until 2027-01 the
//! worker published by itself, and a crash before the next checkpoint lost all of
//! them: 140 MB at a time on a pool with 14 volumes.
//!
//! All IO (chain read, new-segment build, sync) happens outside any gate. The new
//! segment is parked until the manifest in memory names it, the old chain from then on
//! until a manifest without it is durable (`ReplacedLogs`, freed by the checkpoint).
//!
//! The re-anchor takes `apply_gate.write()`, as does the checkpoint for its
//! livelist-tail store and manifest, so each of them sees the other before or after.
//! A tail that moved since the read means that a checkpoint appended records the
//! condensed segment lacks: the next scan tries again. A missing manifest entry means
//! that the clone was dropped.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use parking_lot::{Condvar, Mutex, RwLock};

use super::{ManifestState, Volume};
use crate::apply_gate::ApplyGate;
use crate::cache::PageCache;
use crate::error::Result;
use crate::page::Page;
use crate::page_set::PageSet;
use crate::page_store::PageStore;
use crate::testing::faults::{FaultController, FaultPoint};
use crate::types::{NULL_PAGE, PageId, VolumeOrdinal};

/// Chains the manifest in memory names no longer, parked. The next checkpoint frees them
/// once its manifest is durable. Changes under `apply_gate.write()` only.
pub(super) type ReplacedLogs = Arc<Mutex<PageSet>>;

#[derive(Clone, Copy, Debug)]
pub(super) struct LivelistCondenseParams {
    /// Condense a clone's chain only once it reaches at least this many
    /// segments. 0 disables the worker (it is never started).
    pub min_segments: usize,
    /// Maximum idle park between scans; `notify()` cuts it short.
    pub idle_interval_ms: u64,
}

pub(super) struct LivelistCondenser {
    inner: Arc<Inner>,
    handle: Option<JoinHandle<()>>,
}

struct Inner {
    page_store: Arc<PageStore>,
    page_cache: Arc<PageCache>,
    manifest_state: Arc<Mutex<ManifestState>>,
    apply_gate: Arc<ApplyGate>,
    volumes: Arc<RwLock<HashMap<VolumeOrdinal, Arc<Volume>>>>,
    replaced: ReplacedLogs,
    faults: Arc<FaultController>,
    params: LivelistCondenseParams,
    shutdown: AtomicBool,
    /// Bumped by `notify()`; the worker captures + resets so a signal that
    /// raced past its previous wait isn't lost.
    signal: Mutex<u64>,
    signal_cvar: Condvar,
}

impl LivelistCondenser {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn start(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        manifest_state: Arc<Mutex<ManifestState>>,
        apply_gate: Arc<ApplyGate>,
        volumes: Arc<RwLock<HashMap<VolumeOrdinal, Arc<Volume>>>>,
        replaced: ReplacedLogs,
        faults: Arc<FaultController>,
        params: LivelistCondenseParams,
    ) -> Self {
        let inner = Arc::new(Inner {
            page_store,
            page_cache,
            manifest_state,
            apply_gate,
            volumes,
            replaced,
            faults,
            params,
            shutdown: AtomicBool::new(false),
            signal: Mutex::new(0),
            signal_cvar: Condvar::new(),
        });
        let inner_thread = inner.clone();
        let handle = thread::Builder::new()
            .name("metadb-livelist-condense".into())
            .spawn(move || run_worker(inner_thread))
            .expect("metadb: failed to spawn livelist condense worker");
        Self {
            inner,
            handle: Some(handle),
        }
    }

    pub(super) fn stop(&mut self) {
        self.inner.shutdown.store(true, Ordering::Release);
        let mut sig = self.inner.signal.lock();
        *sig = sig.wrapping_add(1);
        self.inner.signal_cvar.notify_all();
        drop(sig);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for LivelistCondenser {
    fn drop(&mut self) {
        if self.handle.is_some() {
            self.stop();
        }
    }
}

fn run_worker(inner: Arc<Inner>) {
    let idle = Duration::from_millis(inner.params.idle_interval_ms.max(1));
    let mut last_seen_signal = 0u64;
    while !inner.shutdown.load(Ordering::Acquire) {
        if let Err(err) = condense_scan(&inner) {
            tracing::warn!(error = %err, "metadb: livelist condense scan failed");
        }
        let mut sig = inner.signal.lock();
        if *sig == last_seen_signal {
            inner.signal_cvar.wait_for(&mut sig, idle);
        }
        last_seen_signal = *sig;
    }
}

/// One scan: snapshot the volume handles, and for every clone whose
/// persisted livelist chain has grown past the segment threshold, rewrite
/// it to a single condensed segment. Per-volume failures are logged and
/// don't abort the scan. Shutdown is checked between volumes so a stop
/// doesn't wait out a long scan.
fn condense_scan(inner: &Arc<Inner>) -> Result<()> {
    let vol_handles: Vec<(VolumeOrdinal, Arc<Volume>)> = {
        let guard = inner.volumes.read();
        guard.iter().map(|(k, v)| (*k, v.clone())).collect()
    };
    for (vol_ord, vol) in vol_handles {
        if inner.shutdown.load(Ordering::Acquire) {
            break;
        }
        // Cheap gate: non-clone volumes never have a livelist chain
        // (tail == NULL), and a chain below the threshold isn't worth a
        // rewrite. `chain_has_at_least_segments` reads at most
        // `min_segments` head pages.
        let tail0 = vol.page_live_list_tail_pid.load(Ordering::Acquire);
        if tail0 == NULL_PAGE {
            continue;
        }
        let over_threshold = crate::livelist::chain_has_at_least_segments(
            tail0,
            inner.params.min_segments,
            |pid| inner.page_store.read_page(pid),
        )?;
        if !over_threshold {
            continue;
        }
        if let Err(err) = condense_one(inner, vol_ord, &vol, tail0) {
            tracing::warn!(
                vol_ord = vol_ord,
                error = %err,
                "metadb: livelist condense for volume failed"
            );
        }
    }
    Ok(())
}

/// Rewrite `vol`'s persisted livelist chain (anchored at `tail0`) into one
/// condensed segment holding only `live_allocs(chain)`, for the next checkpoint to
/// publish. `false`: a checkpoint or drop came first, nothing has changed.
fn condense_one(
    inner: &Arc<Inner>,
    vol_ord: VolumeOrdinal,
    vol: &Arc<Volume>,
    tail0: PageId,
) -> Result<bool> {
    // 1. Read the chain + cancel matched ALLOC/FREE pairs. No gate: the
    //    persisted segments [head0..tail0] are immutable once written; a
    //    concurrent flush only appends a NEW tail (caught by the re-check
    //    below), never mutates these.
    let read = |pid| inner.page_store.read_page(pid);
    let records = crate::livelist::read_chain_records(tail0, read)?;
    let old_pages = crate::livelist::walk_chain_pages(tail0, read)?;
    let before = records.len();
    let live = crate::livelist::live_allocs(records)?;

    // 2. Build the condensed single segment (prev = NULL) OUTSIDE the gate.
    //    Empty live set => collapse the chain to NULL.
    let checkpoint_lsn = inner.manifest_state.lock().manifest.checkpoint_lsn;
    let mut segment = NewSegment { inner, anchor: NULL_PAGE, pages: 0, checkpoint_lsn };
    if !live.is_empty() {
        let page_count = crate::livelist::segment_pages_for(live.len());
        segment.anchor = inner.page_store.allocate_parked_run(page_count)?;
        segment.pages = page_count as u64;
        let pages = crate::livelist::build_segment_pages(
            segment.anchor,
            &live,
            NULL_PAGE,
            checkpoint_lsn,
            inner.page_store.seal_epoch(),
        );
        let sealed: Vec<(PageId, Arc<Page>)> =
            pages.into_iter().map(|(p, pg)| (p, Arc::new(pg))).collect();
        inner.page_store.write_sealed_page_runs(sealed)?;
        // Durable before a manifest can name it.
        inner.page_store.sync()?;
    }

    // 3. Re-anchor under apply_gate.write() — excludes flush + drop_volume.
    let _gate = inner.apply_gate.write();
    inner
        .faults
        .inject(FaultPoint::LivelistCondensePostSegWriteBeforeManifest)?;
    if vol.page_live_list_tail_pid.load(Ordering::Acquire) != tail0 {
        return Ok(false);
    }
    {
        let mut mstate = inner.manifest_state.lock();
        // drop_volume leaves the tail atomic untouched.
        let mut volumes = mstate.manifest.volumes.iter_mut();
        let Some(entry) = volumes.find(|v| v.ord == vol_ord) else {
            return Ok(false);
        };
        entry.page_live_list_head_pid = segment.anchor;
        entry.page_live_list_tail_pid = segment.anchor;
    }
    vol.page_live_list_head_pid.store(segment.anchor, Ordering::Release);
    vol.page_live_list_tail_pid.store(segment.anchor, Ordering::Release);
    segment.is_in_manifest();
    inner.page_store.park_each(old_pages.iter().copied());
    inner.replaced.lock().extend(old_pages);
    tracing::debug!(
        vol_ord = vol_ord,
        records_before = before,
        records_after = live.len(),
        "metadb: livelist condensed clone chain"
    );
    Ok(true)
}

/// Gives its pages back unless the manifest came to name them.
struct NewSegment<'a> {
    inner: &'a Inner,
    anchor: PageId,
    pages: u64,
    checkpoint_lsn: crate::types::Lsn,
}

impl NewSegment<'_> {
    fn is_in_manifest(&mut self) {
        let pages = std::mem::take(&mut self.pages);
        self.inner.page_store.unpark_each(self.anchor..self.anchor + pages);
    }
}

impl Drop for NewSegment<'_> {
    fn drop(&mut self) {
        if self.pages == 0 {
            return;
        }
        let pages: Vec<PageId> = (self.anchor..self.anchor + self.pages).collect();
        if let Err(err) = self.inner.page_store.free_parked(&pages, self.checkpoint_lsn) {
            tracing::warn!(error = %err, "metadb: a livelist segment nobody uses was not freed");
        }
    }
}

/// Test/one-shot synchronous driver: run a single condense scan on the
/// caller thread (no background worker), so tests can assert chain
/// shrinkage deterministically without racing the worker. Mirrors
/// `async_reclaim::test_run_lineage_gc_cycle`.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(in crate::db) fn run_condense_scan_once(
    page_store: Arc<PageStore>,
    page_cache: Arc<PageCache>,
    manifest_state: Arc<Mutex<ManifestState>>,
    apply_gate: Arc<ApplyGate>,
    volumes: Arc<RwLock<HashMap<VolumeOrdinal, Arc<Volume>>>>,
    replaced: ReplacedLogs,
    faults: Arc<FaultController>,
    params: LivelistCondenseParams,
) -> Result<()> {
    let inner = Arc::new(Inner {
        page_store,
        page_cache,
        manifest_state,
        apply_gate,
        volumes,
        replaced,
        faults,
        params,
        shutdown: AtomicBool::new(false),
        signal: Mutex::new(0),
        signal_cvar: Condvar::new(),
    });
    condense_scan(&inner)
}
