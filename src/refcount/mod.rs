//! Paged-array + delta refcount store.
//!
//! The blocks are dealt out to the shards in groups ([`RcKeys`]). Each shard
//! owns a paged array of counts; reads / writes go to a `DeltaMap`
//! first and fall back to the on-disk array on miss. Apply lanes
//! drain delta into pages at commit boundaries.
//!
//! # Concurrency model
//!
//! - One [`RcShard`] per shard, with its own delta + array.
//! - Apply path serialises through the shard's `ApplyLane`; the lane
//!   worker holds the delta lock briefly to merge ops, then the array
//!   lock to flush.
//! - Read path takes the delta lock (read), peeks pending value,
//!   falls back to the array on miss.

pub mod array;
pub(crate) mod condense_turns;
pub mod delta;
pub(crate) mod delta_run;
mod group;
pub mod overlay;
mod page;
pub(crate) mod segment_dir;
pub mod shard;

pub use array::PagedRefcountArray;
pub use delta::DeltaMap;
pub use page::{GROUP_PBAS, RcKeys, SLOT_PBAS};
pub use shard::RcShard;

use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{MetaDbError, Result};
use crate::types::Lsn;

/// `prev + delta`.
pub fn apply_delta_pure(prev: u32, delta: i64) -> Result<u32> {
    let new = i64::from(prev).checked_add(delta);
    new.and_then(|new| u32::try_from(new).ok()).ok_or_else(|| {
        let what = if delta < 0 { "underflow" } else { "overflow" };
        MetaDbError::InvalidArgument(format!("refcount {what}: {prev} {delta:+}"))
    })
}

/// Count of decref-underflows clamped to a benign no-op, across both the
/// stage merge and the array-apply flush, all shards.
static UNDERFLOW_CLAMPED: AtomicU64 = AtomicU64::new(0);

/// Total decref-underflows skipped as benign double-decrefs. A non-zero
/// value means a double-decref of an already-freed PBA was absorbed
/// rather than poisoning the commit / checkpoint pipeline.
pub fn underflow_clamped_total() -> u64 {
    UNDERFLOW_CLAMPED.load(Ordering::Relaxed)
}

/// Count of plain read-side merge underflows floored to rc=0 (vs propagated as
/// an Err), across `RcShard::lookup_entry` (`get` / `get_many`), all shards.
static READ_UNDERFLOW_FLOORED: AtomicU64 = AtomicU64::new(0);

/// Count of data-page reads served from the dirty-staged overlay
/// (staged-but-not-yet-durable checkpoint pages), all shards.
static STAGED_OVERLAY_HITS: AtomicU64 = AtomicU64::new(0);

/// Total rc data-page reads served from the dirty-staged overlay. Each
/// hit is a read that, pre-overlay, would have raced the checkpoint's
/// deferred page write: for a fresh page it would have read unwritten
/// disk zeros (`PageMagicMismatch` → commit error), for a re-staged page
/// it COULD have read pre-fold content if the LRU had evicted the staged
/// copy (silent rc under-count). Non-zero under load is expected and
/// healthy — it proves the overlay is absorbing the race.
pub fn staged_overlay_hits_total() -> u64 {
    STAGED_OVERLAY_HITS.load(Ordering::Relaxed)
}

#[inline]
pub(crate) fn note_staged_overlay_hit() {
    let total = STAGED_OVERLAY_HITS.fetch_add(1, Ordering::Relaxed) + 1;
    // Power-of-two rate limit: ~40 lines over a process lifetime, just
    // enough to confirm in logs that the overlay is absorbing the
    // checkpoint-window race (each hit was a PageMagicMismatch commit
    // error or a silent rc under-count pre-overlay).
    if total.is_power_of_two() {
        tracing::info!(
            target: "onyx_metadb::refcount::staged_overlay",
            hits_total = total,
            "rc read served from dirty-staged checkpoint overlay"
        );
    }
}

/// Total read-side merge underflows floored to rc=0. A non-zero value
/// means a read observed a transiently-inconsistent `(delta_active,
/// array)` sample — the value's logical floor is 0 and the read returned
/// 0 instead of failing an unrelated commit's apply. See
/// [`merge_read_or_floor`].
pub fn read_underflow_floored_total() -> u64 {
    READ_UNDERFLOW_FLOORED.load(Ordering::Relaxed)
}

/// Read-side merge: compute `prev ⊕ delta`, flooring a decref-underflow
/// to rc=0 instead of erroring. Overflow (delta >= 0) still errors —
/// that is never benign.
///
/// Why this exists: plain `RcShard::get` / `get_many` sample pending slots and
/// the array without holding `fold_lock`. During publish-before-clear they can
/// observe a base that already folded a pending decref while still seeing that
/// same pending delta, double-counting it and computing a negative rc. The
/// logical read floor is 0. Mutation paths do not use this helper: `stage` and
/// `stage_batch` validate `fold_epoch` under `fold_lock` and all slot guards, so
/// an underflow in their coherent sample is a real model error.
#[inline]
pub(crate) fn merge_read_or_floor(prev: u32, delta: i64) -> Result<u32> {
    match apply_delta_pure(prev, delta) {
        Ok(count) => Ok(count),
        Err(_) if delta < 0 => {
            let total = READ_UNDERFLOW_FLOORED.fetch_add(1, Ordering::Relaxed) + 1;
            // Power-of-two rate limit so a burst can't flood the log.
            if total.is_power_of_two() {
                tracing::warn!(
                    target: "onyx_metadb::refcount::read_floor",
                    delta,
                    prev_rc = prev,
                    floored_total = total,
                    "rc read merge underflow floored to 0 (transient checkpoint/apply race); \
                     value's logical floor is 0"
                );
            }
            Ok(0)
        }
        Err(err) => Err(err),
    }
}

/// Record (and rate-limited-warn) that a decref past zero was skipped.
/// `site` distinguishes the stage merge ("stage") from the array-apply
/// flush ("array").
pub(crate) fn note_decref_underflow_skip(delta: i64, lsn: Lsn, prev_rc: u32, site: &'static str) {
    let total = UNDERFLOW_CLAMPED.fetch_add(1, Ordering::Relaxed) + 1;
    // Power-of-two rate limit so a storm of clamps can't flood the log.
    if total.is_power_of_two() {
        tracing::warn!(
            target: "onyx_metadb::refcount::stage_underflow",
            delta,
            lsn,
            prev_rc,
            site,
            clamped_total = total,
            "rc decref past zero skipped (benign double-decref); count left unchanged"
        );
    }
}

/// Like [`apply_delta_pure`] but a decref that would underflow is a
/// benign no-op: the count is left at `prev` (already its floor) rather
/// than erroring, so a double-decref of an already-freed PBA cannot
/// poison the apply / checkpoint pipeline. Overflow still errors. The
/// returned `bool` is `true` when an underflow was skipped, so the
/// caller can record it via [`note_decref_underflow_skip`].
pub(crate) fn apply_delta_or_skip(prev: u32, delta: i64) -> Result<(u32, bool)> {
    match apply_delta_pure(prev, delta) {
        Ok(count) => Ok((count, false)),
        Err(_) if delta < 0 => Ok((prev, true)),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod apply_delta_tests {
    use super::*;

    #[test]
    fn a_count_that_does_not_fit_is_an_error() {
        assert_eq!(apply_delta_pure(2, 3).unwrap(), 5);
        assert_eq!(apply_delta_pure(2, -2).unwrap(), 0);
        assert_eq!(apply_delta_pure(1, i64::from(u32::MAX) - 1).unwrap(), u32::MAX);
        assert!(apply_delta_pure(u32::MAX, 1).is_err());
        assert!(apply_delta_pure(0, -1).is_err());
        assert!(apply_delta_pure(1, i64::MAX).is_err());
        assert!(apply_delta_pure(0, i64::MIN).is_err());
    }

    #[test]
    fn apply_delta_or_skip_skips_decref_underflow_but_errors_on_overflow() {
        // Decref past zero -> benign skip (count left at prev, flagged).
        assert_eq!(apply_delta_or_skip(0, -1).unwrap(), (0, true));
        assert_eq!(apply_delta_or_skip(1, -3).unwrap(), (1, true));
        // A decref that does NOT underflow applies normally.
        assert_eq!(apply_delta_or_skip(2, -1).unwrap(), (1, false));
        // Overflow still errors — never silently absorbed.
        assert!(apply_delta_or_skip(u32::MAX, 1).is_err());
    }

    #[test]
    fn merge_read_or_floor_floors_underflow_to_zero_passes_through_normal() {
        // Decref past zero on a read merge -> rc=0 floor, counter bumps.
        let before = read_underflow_floored_total();
        assert_eq!(merge_read_or_floor(0, -1).unwrap(), 0);
        assert!(read_underflow_floored_total() > before);
        assert_eq!(merge_read_or_floor(1, -3).unwrap(), 0);
        assert_eq!(merge_read_or_floor(2, -1).unwrap(), 1);
        // Overflow (delta >= 0) still errors — never floored.
        assert!(merge_read_or_floor(u32::MAX, 1).is_err());
    }
}
