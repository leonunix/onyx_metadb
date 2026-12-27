//! Lifecycle work too large for one journal record or one gate hold, done as a
//! sequence of bounded steps. Each step is one record, atomic and replayable
//! by itself; between two steps nothing is held and commits proceed.

use std::time::{Duration, Instant};

use super::*;
use crate::lifecycle_log::LifecycleOp;

/// LBAs one step covers at most: what the write gates are held for, and what
/// the replay of one record has to redo.
pub(super) const CHUNK_LBAS: u64 = 1 << 18;
const MIN_CHUNK_LBAS: u64 = 1 << 12;
const GATE_BUDGET: Duration = Duration::from_millis(400);

/// Mappings given up since the last checkpoint above which the steps wait for
/// the next one. The more it has to publish the longer it takes, and a client's
/// write buffer gets no space back before it is done: while a volume of 12 TiB
/// was deleted under load, four times as much made checkpoints of 3-17 s, took up
/// to a quarter of the writes and stopped them for seconds at a time. With this
/// many they are as fast as without the deletion, and an idle pool deletes just
/// as fast.
const MAX_UNPUBLISHED: usize = 1 << 20;

/// Mappings given up in the BFG that is open.
///
/// What else is in the L2P buffer does not count. It once did, and on a busy volume
/// every TRIM then forced a checkpoint: with a write buffer that is full all the time,
/// its space came back only after two of them instead of one.
#[derive(Default)]
pub(crate) struct GivenUp(Mutex<(crate::types::Bfg, usize)>);

impl GivenUp {
    /// Count more of them. True: the steps have to wait for a checkpoint.
    fn add(&self, open: crate::types::Bfg, mappings: usize) -> bool {
        let mut given_up = self.0.lock();
        if given_up.0 != open {
            *given_up = (open, 0);
        }
        given_up.1 += mappings;
        given_up.1 > MAX_UNPUBLISHED
    }
}

#[derive(Default)]
pub(super) struct ChunksDone {
    pub(super) count: usize,
    pub(super) last_lsn: Option<Lsn>,
}

/// What a step that did something reports.
pub(super) struct StepDone {
    pub(super) lsn: Lsn,
    /// How much of the time it may keep commits waiting for it took: 1 is all.
    pub(super) budget_used: f64,
}

#[derive(Default)]
pub(super) struct StepTimes {
    pub(super) drop_gate_wait: Duration,
    pub(super) apply_gate_wait: Duration,
    pub(super) plan: Duration,
    pub(super) journal: Duration,
    pub(super) turn_wait: Duration,
    pub(super) apply: Duration,
}

/// LBAs for the step after one of `chunk_lbas` that used `budget_used`.
/// Snapshots make each LBA dearer (the pin probe walks their trees) and so does
/// load; keep the commit stall bounded, not the chunk size. Neither lasts, and a
/// small chunk costs as much overhead as a large one, so it grows back.
fn next_chunk_lbas(chunk_lbas: u64, budget_used: f64) -> u64 {
    if budget_used > 1.0 {
        (chunk_lbas / 2).max(MIN_CHUNK_LBAS)
    } else if budget_used < 0.25 {
        (chunk_lbas * 2).min(CHUNK_LBAS)
    } else {
        chunk_lbas
    }
}

impl Db {
    /// A step gave up `mappings`. It must hold no gate.
    pub(super) fn gave_up(&self, mappings: usize) -> Result<()> {
        if self.given_up.add(self.bfg.open_bfg(), mappings) {
            self.flush_with_gate(crate::metrics::FlushKind::Forced)?;
        }
        Ok(())
    }

    /// Run a lifecycle op, which must hold no gate on return, and once more
    /// after a checkpoint if the journal was full of records no manifest
    /// covers yet. Such an op has written nothing.
    pub(super) fn with_journal_room<T>(&self, mut op: impl FnMut() -> Result<T>) -> Result<T> {
        match op() {
            Err(MetaDbError::OutOfSpace) if self.commit_poison_error().is_none() => {
                self.flush_with_gate(crate::metrics::FlushKind::Forced)?;
                op()
            }
            other => other,
        }
    }

    /// Run `step` over `[start, end)` in chunks. `next_mapped(lba)` returns the
    /// first LBA at or after `lba` worth visiting, so unmapped space is free.
    /// `step` returns `None` for a chunk it had nothing to do in, and must hold
    /// no gate on return.
    pub(super) fn for_each_chunk(
        &self,
        start: Lba,
        end: Lba,
        mut next_mapped: impl FnMut(Lba) -> Result<Option<Lba>>,
        mut step: impl FnMut(Lba, Lba) -> Result<Option<StepDone>>,
    ) -> Result<ChunksDone> {
        let mut done = ChunksDone::default();
        let mut chunk_lbas = CHUNK_LBAS;
        let mut cursor = start;
        while cursor < end {
            let next = next_mapped(cursor)?.map(|lba| lba.max(cursor));
            let Some(next) = next.filter(|&lba| lba < end) else {
                break;
            };
            cursor = next.saturating_add(chunk_lbas).min(end);
            let stepped = self.with_journal_room(|| step(next, cursor))?;
            if let Some(StepDone { lsn, budget_used }) = stepped {
                done.count += 1;
                done.last_lsn = Some(lsn);
                chunk_lbas = next_chunk_lbas(chunk_lbas, budget_used);
            }
        }
        Ok(done)
    }

    /// One bounded lifecycle op under every write gate: `plan` reads what is to
    /// be done (`None`: nothing) and names the record, `apply` does it at the
    /// given LSN.
    ///
    /// Crash safety: `apply` must stage all its effects into the BFG it is
    /// given. The record counts as covered only by that BFG's manifest or a
    /// later one, so a recovered state has either all of the effects, or none
    /// and the record to replay.
    pub(super) fn lifecycle_step<P>(
        &self,
        times: &mut StepTimes,
        plan: impl FnOnce() -> Result<Option<(LifecycleOp, P)>>,
        apply: impl FnOnce(Lsn, crate::types::Bfg, P) -> Result<()>,
    ) -> Result<Option<StepDone>> {
        let mut mark = Instant::now();
        let mut lap = |into: &mut Duration| {
            let now = Instant::now();
            *into = now - std::mem::replace(&mut mark, now);
        };
        let _drop_guard = self.drop_gate.write();
        lap(&mut times.drop_gate_wait);
        let gated = Instant::now();
        let bfg_guard = self.bfg.enter();
        let _apply_guard = self.apply_gate.write();
        lap(&mut times.apply_gate_wait);

        let planned = plan();
        lap(&mut times.plan);
        let Some((op, plan)) = planned? else {
            return Ok(None);
        };
        let submitted = self.submit_lifecycle_op(&op, bfg_guard.bfg());
        lap(&mut times.journal);
        let slot = submitted?;
        let lsn = slot.lsn();
        bfg_guard.record_lsn(lsn);
        self.faults.inject(FaultPoint::CommitPostWalBeforeApply)?;
        // Under apply_gate.write no one else can apply, so the wait is
        // defensive and usually passes immediately.
        self.wait_for_global_apply_turn(lsn)?;
        lap(&mut times.turn_wait);
        let applied = apply(lsn, bfg_guard.bfg(), plan);
        lap(&mut times.apply);
        applied?;
        self.faults
            .inject(FaultPoint::CommitPostApplyBeforeLsnBump)?;
        slot.finish()?;
        Ok(Some(StepDone {
            lsn,
            budget_used: gated.elapsed().div_duration_f64(GATE_BUDGET),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_shrink_under_load_and_grow_back() {
        let mut lbas = CHUNK_LBAS;
        for _ in 0..20 {
            lbas = next_chunk_lbas(lbas, 1.5);
        }
        assert_eq!(lbas, MIN_CHUNK_LBAS);
        assert_eq!(next_chunk_lbas(lbas, 0.5), lbas);
        for _ in 0..20 {
            lbas = next_chunk_lbas(lbas, 0.1);
        }
        assert_eq!(lbas, CHUNK_LBAS);
    }
}
