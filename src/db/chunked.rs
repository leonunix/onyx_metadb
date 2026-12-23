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

#[derive(Default)]
pub(super) struct ChunksDone {
    pub(super) count: usize,
    pub(super) last_lsn: Option<Lsn>,
}

/// What a step that did something reports.
pub(super) struct StepDone {
    pub(super) lsn: Lsn,
    /// It kept the commits waiting for longer than it should.
    pub(super) too_long: bool,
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

impl Db {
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
            if let Some(StepDone { lsn, too_long }) = stepped {
                done.count += 1;
                done.last_lsn = Some(lsn);
                // Snapshots make each LBA dearer (the pin probe walks their
                // trees); keep the commit stall bounded, not the chunk size.
                if too_long {
                    chunk_lbas = (chunk_lbas / 2).max(MIN_CHUNK_LBAS);
                }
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
            too_long: gated.elapsed() > GATE_BUDGET,
        }))
    }
}
