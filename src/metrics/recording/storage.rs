use std::sync::atomic::Ordering;
use std::time::Duration;

use super::super::*;

impl MetaMetrics {
    pub(crate) fn record_checkpoint_sync_phase(
        &self,
        bfg: crate::types::Bfg,
        kind: FlushKind,
        phase: CheckpointSyncPhase,
        last_applied_lsn: Option<u64>,
    ) {
        let transition_unix_us = unix_micros();
        let kind_code = match kind {
            FlushKind::Steady => 0,
            FlushKind::Forced => 1,
        };
        let mut state = self.checkpoint_sync_state.write();
        if phase == CheckpointSyncPhase::CycleStart
            || state.bfg != bfg
            || state.sync_started_unix_us == 0
        {
            state.sync_started_unix_us = transition_unix_us;
        }
        state.bfg = bfg;
        state.kind = kind_code;
        state.phase = phase as u64;
        state.transition_seq = state.transition_seq.saturating_add(1);
        state.phase_started_unix_us = transition_unix_us;
        let published = *state;
        drop(state);
        let commit_success = self.commit_success.load(Ordering::Relaxed);
        tracing::info!(
            target: "metadb_checkpoint_phase",
            lane = "sync_cycle",
            bfg,
            kind = ?kind,
            phase = phase.as_str(),
            phase_code = phase as u8,
            phase_seq = published.transition_seq,
            cycle_started_unix_us = published.sync_started_unix_us,
            transition_unix_us,
            commit_success,
            last_applied_lsn = last_applied_lsn.unwrap_or_default(),
            last_applied_valid = last_applied_lsn.is_some(),
            "metadb: checkpoint phase transition"
        );
    }

    pub(crate) fn record_checkpoint_quiesce_phase(
        &self,
        bfg: crate::types::Bfg,
        phase: CheckpointQuiescePhase,
    ) {
        let transition_unix_us = unix_micros();
        let mut state = self.checkpoint_quiesce_state.write();
        if phase == CheckpointQuiescePhase::Quiesce
            || state.bfg != bfg
            || state.quiesce_started_unix_us == 0
        {
            state.quiesce_started_unix_us = transition_unix_us;
        }
        state.bfg = bfg;
        state.phase = phase as u64;
        state.transition_seq = state.transition_seq.saturating_add(1);
        state.phase_started_unix_us = transition_unix_us;
        let published = *state;
        drop(state);
        let commit_success = self.commit_success.load(Ordering::Relaxed);
        tracing::info!(
            target: "metadb_checkpoint_phase",
            lane = "quiesce",
            bfg,
            phase = phase.as_str(),
            phase_code = phase as u8,
            phase_seq = published.transition_seq,
            cycle_started_unix_us = published.quiesce_started_unix_us,
            transition_unix_us,
            commit_success,
            "metadb: checkpoint phase transition"
        );
    }

    pub(crate) fn set_rc_checkpoint_mode(&self, bfg_threads: bool, streaming: bool) {
        let mode = if !bfg_threads {
            0
        } else if streaming {
            2
        } else {
            1
        };
        self.rc_checkpoint_mode.store(mode, Ordering::Relaxed);
    }

    pub(crate) fn record_flush_attempt(&self, kind: FlushKind) {
        self.flush_calls.fetch_add(1, Ordering::Relaxed);
        match kind {
            FlushKind::Steady => self.flush_calls_steady.fetch_add(1, Ordering::Relaxed),
            FlushKind::Forced => self.flush_calls_forced.fetch_add(1, Ordering::Relaxed),
        };
    }

    pub(crate) fn record_flush_total(&self, kind: FlushKind, total: Duration) {
        record_duration(&self.flush_total_us, &self.flush_total_max_us, total);
        let (us_slot, max_slot) = match kind {
            FlushKind::Steady => (&self.flush_total_us_steady, &self.flush_total_max_us_steady),
            FlushKind::Forced => (&self.flush_total_us_forced, &self.flush_total_max_us_forced),
        };
        record_duration(us_slot, max_slot, total);
    }

    pub(crate) fn record_flush_gate_wait(&self, elapsed: Duration) {
        record_duration(
            &self.flush_gate_wait_us,
            &self.flush_gate_wait_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_flush_gate_hold(&self, elapsed: Duration) {
        record_duration(
            &self.flush_gate_hold_us,
            &self.flush_gate_hold_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_flush_dedup_drain(&self, elapsed: Duration) {
        record_duration(
            &self.flush_dedup_drain_us,
            &self.flush_dedup_drain_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_flush_l2p_fold(&self, elapsed: Duration) {
        record_duration(
            &self.flush_l2p_fold_us,
            &self.flush_l2p_fold_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_flush_sample(&self, kind: FlushKind, elapsed: Duration) {
        record_duration(&self.flush_sample_us, &self.flush_sample_max_us, elapsed);
        let (us_slot, max_slot) = match kind {
            FlushKind::Steady => (
                &self.flush_sample_us_steady,
                &self.flush_sample_max_us_steady,
            ),
            FlushKind::Forced => (
                &self.flush_sample_us_forced,
                &self.flush_sample_max_us_forced,
            ),
        };
        record_duration(us_slot, max_slot, elapsed);
    }

    /// Sample-phase sub-breakdown. `lock` is the time waiting for every
    /// L2P shard write lock; `l2p_walk` is the dirty-set snapshot loop
    /// over all `(volume, shard)` pairs; `rc_drain` is the per-shard
    /// `RcShard::begin_checkpoint` parallel wall. In streaming mode the last
    /// value includes bounded RC data-page writes; use
    /// `flush_rc_fold_lock_wait_us`, `flush_rc_fold_service_us`, and
    /// `flush_rc_stream_service_us` for the per-shard wait/service split. Those
    /// values are sums across parallel shards, not wall regions to add to this
    /// duration. All three wall regions add up to `flush_sample_us` modulo timer
    /// overhead.
    pub(crate) fn record_flush_sample_breakdown(
        &self,
        lock: Duration,
        l2p_walk: Duration,
        rc_drain: Duration,
    ) {
        record_duration(
            &self.flush_sample_lock_us,
            &self.flush_sample_lock_max_us,
            lock,
        );
        record_duration(
            &self.flush_sample_l2p_walk_us,
            &self.flush_sample_l2p_walk_max_us,
            l2p_walk,
        );
        record_duration(
            &self.flush_sample_rc_drain_us,
            &self.flush_sample_rc_drain_max_us,
            rc_drain,
        );
    }

    /// Record sample-phase workload size for one flush. Called from the
    /// in-gate sample loop with the totals of L2P dirty pages observed,
    /// refcount delta entries drained, total refcount data pages staged, and
    /// the freshly-allocated subset. Kind-agnostic — pair with `flush_calls_*`
    /// to compute per-flush averages, or watch the `_max` siblings to
    /// see whether sample-phase workload is itself growing over time.
    pub(crate) fn record_flush_sample_workload(
        &self,
        l2p_dirty_pages: usize,
        rc_drained_deltas: usize,
        rc_fresh_pages: usize,
        rc_staged_pages: usize,
    ) {
        let l2p = l2p_dirty_pages as u64;
        let drained = rc_drained_deltas as u64;
        let fresh = rc_fresh_pages as u64;
        let staged = rc_staged_pages as u64;
        self.flush_sample_l2p_dirty_pages
            .fetch_add(l2p, Ordering::Relaxed);
        fetch_max(&self.flush_sample_l2p_dirty_pages_max, l2p);
        self.flush_sample_rc_drained_deltas
            .fetch_add(drained, Ordering::Relaxed);
        fetch_max(&self.flush_sample_rc_drained_deltas_max, drained);
        self.flush_sample_rc_fresh_pages
            .fetch_add(fresh, Ordering::Relaxed);
        fetch_max(&self.flush_sample_rc_fresh_pages_max, fresh);
        self.flush_sample_rc_staged_pages
            .fetch_add(staged, Ordering::Relaxed);
        fetch_max(&self.flush_sample_rc_staged_pages_max, staged);
    }

    pub(crate) fn record_flush_rc_stream(
        &self,
        calls: u64,
        pages: u64,
        service_us: u64,
        max_chunk_us: u64,
        max_chunk_pages: u64,
    ) {
        self.flush_rc_stream_calls
            .fetch_add(calls, Ordering::Relaxed);
        self.flush_rc_stream_pages
            .fetch_add(pages, Ordering::Relaxed);
        self.flush_rc_stream_service_us
            .fetch_add(service_us, Ordering::Relaxed);
        fetch_max(&self.flush_rc_stream_max_chunk_us, max_chunk_us);
        fetch_max(&self.flush_rc_stream_max_chunk_pages, max_chunk_pages);
    }

    pub(crate) fn record_flush_rc_delta_shadow(
        &self,
        runs: u64,
        records: u64,
        pages: u64,
        payload_bytes: u64,
        encode_us: u64,
        encode_max_us: u64,
        verify_us: u64,
        verify_max_us: u64,
        errors: u64,
    ) {
        self.flush_rc_delta_shadow_runs
            .fetch_add(runs, Ordering::Relaxed);
        self.flush_rc_delta_shadow_records
            .fetch_add(records, Ordering::Relaxed);
        self.flush_rc_delta_shadow_pages
            .fetch_add(pages, Ordering::Relaxed);
        self.flush_rc_delta_shadow_payload_bytes
            .fetch_add(payload_bytes, Ordering::Relaxed);
        self.flush_rc_delta_shadow_encode_us
            .fetch_add(encode_us, Ordering::Relaxed);
        fetch_max(&self.flush_rc_delta_shadow_encode_max_us, encode_max_us);
        self.flush_rc_delta_shadow_verify_us
            .fetch_add(verify_us, Ordering::Relaxed);
        fetch_max(&self.flush_rc_delta_shadow_verify_max_us, verify_max_us);
        self.flush_rc_delta_shadow_errors
            .fetch_add(errors, Ordering::Relaxed);
    }

    /// v27: one flush's authoritative delta-run segment work — `appends`
    /// segments totalling `pages` data pages / `bytes` payload, plus `dir_pages`
    /// segment-directory chain pages, with `overlay_entries` the largest per-shard
    /// overlay size observed this flush (a gauge).
    pub(crate) fn record_flush_rc_segment(
        &self,
        appends: u64,
        pages: u64,
        bytes: u64,
        dir_pages: u64,
        overlay_entries: u64,
        condenses: u64,
    ) {
        self.flush_rc_segment_appends
            .fetch_add(appends, Ordering::Relaxed);
        self.flush_rc_segment_pages
            .fetch_add(pages, Ordering::Relaxed);
        self.flush_rc_segment_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        self.flush_rc_segment_dir_pages
            .fetch_add(dir_pages, Ordering::Relaxed);
        fetch_max(&self.flush_rc_segment_overlay_entries_max, overlay_entries);
        self.flush_rc_segment_condenses
            .fetch_add(condenses, Ordering::Relaxed);
    }

    pub(crate) fn record_flush_rc_fold_service(&self, service_us: u64) {
        self.flush_rc_fold_service_us
            .fetch_add(service_us, Ordering::Relaxed);
        fetch_max(&self.flush_rc_fold_service_max_us, service_us);
    }

    /// Record one checkpoint's sum of per-shard `fold_lock.write()` waits.
    pub(crate) fn record_flush_rc_fold_lock_wait(&self, wait_sum_us: u64) {
        self.flush_rc_fold_lock_wait_us
            .fetch_add(wait_sum_us, Ordering::Relaxed);
        fetch_max(&self.flush_rc_fold_lock_wait_max_us, wait_sum_us);
    }

    /// Count page/byte work that completed outside the `flush_io_us` timer.
    /// Streaming RC writes use this after their own service timer has already
    /// been recorded, keeping count coverage without corrupting phase timing.
    pub(crate) fn record_flush_io_pages(&self, pages: u64) {
        self.flush_pages_written.fetch_add(pages, Ordering::Relaxed);
        let bytes = pages.saturating_mul(crate::config::PAGE_SIZE as u64);
        self.flush_io_bytes_total
            .fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn record_flush_io(&self, elapsed: Duration, pages: usize) {
        record_duration(&self.flush_io_us, &self.flush_io_max_us, elapsed);
        self.record_flush_io_pages(pages as u64);
    }

    pub(crate) fn record_meta_io_write_batch(&self, ops: usize, bytes: usize, elapsed: Duration) {
        if ops == 0 {
            return;
        }
        self.meta_io_write_calls.fetch_add(1, Ordering::Relaxed);
        self.meta_io_write_ops
            .fetch_add(ops as u64, Ordering::Relaxed);
        self.meta_io_write_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        record_duration(&self.meta_io_write_us, &self.meta_io_write_max_us, elapsed);
        fetch_max(&self.meta_io_write_batch_ops_max, ops as u64);
        fetch_max(&self.meta_io_write_batch_bytes_max, bytes as u64);
    }

    pub(crate) fn record_meta_io_read_batch(&self, ops: usize, bytes: usize, elapsed: Duration) {
        if ops == 0 {
            return;
        }
        self.meta_io_read_calls.fetch_add(1, Ordering::Relaxed);
        self.meta_io_read_ops
            .fetch_add(ops as u64, Ordering::Relaxed);
        self.meta_io_read_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        record_duration(&self.meta_io_read_us, &self.meta_io_read_max_us, elapsed);
        fetch_max(&self.meta_io_read_batch_ops_max, ops as u64);
    }

    pub(crate) fn record_meta_io_fsync(&self, elapsed: Duration) {
        self.meta_io_fsync_calls.fetch_add(1, Ordering::Relaxed);
        record_duration(&self.meta_io_fsync_us, &self.meta_io_fsync_max_us, elapsed);
    }

    pub(crate) fn record_meta_io_write_uring_lock_wait(&self, elapsed: Duration) {
        self.meta_io_write_uring_lock_acquires
            .fetch_add(1, Ordering::Relaxed);
        record_duration(
            &self.meta_io_write_uring_lock_wait_us,
            &self.meta_io_write_uring_lock_wait_max_us,
            elapsed,
        );
    }

    /// Called by the centralised `IoSubmitter` once per submit-and-wait
    /// iteration. `pulled` = SQEs pushed *this iteration*, `inflight` =
    /// in-flight ops at submit time, `channel_pending` = `rx.len()`
    /// before the drain. Iterations with no new SQEs (pure CQE harvest
    /// rounds) still bump `iterations` so the average batch is accurate.
    pub(crate) fn record_io_submitter_iteration(
        &self,
        pulled: usize,
        inflight: usize,
        channel_pending: usize,
    ) {
        self.io_submitter_iterations.fetch_add(1, Ordering::Relaxed);
        if pulled > 0 {
            self.io_submitter_sqes_submitted
                .fetch_add(pulled as u64, Ordering::Relaxed);
        }
        fetch_max(&self.io_submitter_submit_batch_size_max, pulled as u64);
        fetch_max(&self.io_submitter_inflight_max, inflight as u64);
        fetch_max(
            &self.io_submitter_channel_pending_max,
            channel_pending as u64,
        );
    }

    /// Called once per bg op the submitter has to park in its deferred
    /// queue because `inflight_bg` is at the cap.
    pub(crate) fn record_io_submitter_bg_deferred(&self) {
        self.io_submitter_bg_deferred
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Sampled once per submitter iteration. Tracks the bg admission
    /// gate's high-water marks.
    pub(crate) fn record_io_submitter_bg_inflight(&self, inflight_bg: usize, deferred: usize) {
        fetch_max(&self.io_submitter_bg_inflight_max, inflight_bg as u64);
        fetch_max(&self.io_submitter_bg_deferred_max, deferred as u64);
    }

    pub(crate) fn record_l2p_writeback_cycle(&self, did_work: bool) {
        self.l2p_writeback_cycles.fetch_add(1, Ordering::Relaxed);
        if did_work {
            self.l2p_writeback_cycles_with_work
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_l2p_writeback_seal(&self, elapsed: Duration, pages: usize) {
        record_duration(
            &self.l2p_writeback_seal_us,
            &self.l2p_writeback_seal_max_us,
            elapsed,
        );
        self.l2p_writeback_shards_flushed
            .fetch_add(1, Ordering::Relaxed);
        if pages > 0 {
            self.l2p_writeback_pages_written
                .fetch_add(pages as u64, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_l2p_writeback_io(&self, elapsed: Duration, bytes: usize) {
        record_duration(
            &self.l2p_writeback_io_us,
            &self.l2p_writeback_io_max_us,
            elapsed,
        );
        if bytes > 0 {
            self.l2p_writeback_io_bytes_total
                .fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_l2p_writeback_install(
        &self,
        elapsed: Duration,
        promoted: usize,
        kept: usize,
    ) {
        record_duration(
            &self.l2p_writeback_install_us,
            &self.l2p_writeback_install_max_us,
            elapsed,
        );
        if promoted > 0 {
            self.l2p_writeback_pages_promoted
                .fetch_add(promoted as u64, Ordering::Relaxed);
        }
        if kept > 0 {
            self.l2p_writeback_pages_kept_dirty
                .fetch_add(kept as u64, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_l2p_writeback_error(&self) {
        self.l2p_writeback_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_l2p_writeback_target_skip(&self) {
        self.l2p_writeback_target_skips
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_flush_io_seal(&self, elapsed: Duration) {
        record_duration(&self.flush_io_seal_us, &self.flush_io_seal_max_us, elapsed);
    }

    pub(crate) fn record_flush_io_page_write(&self, elapsed: Duration) {
        record_duration(
            &self.flush_io_page_write_us,
            &self.flush_io_page_write_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_flush_io_rc_meta(&self, elapsed: Duration) {
        record_duration(
            &self.flush_io_rc_meta_us,
            &self.flush_io_rc_meta_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_flush_io_sync(&self, elapsed: Duration) {
        record_duration(&self.flush_io_sync_us, &self.flush_io_sync_max_us, elapsed);
    }

    pub(crate) fn record_flush_manifest(&self, elapsed: Duration) {
        record_duration(
            &self.flush_manifest_us,
            &self.flush_manifest_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_flush_manifest_stage(&self, elapsed: Duration) {
        record_duration(
            &self.flush_manifest_stage_us,
            &self.flush_manifest_stage_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_flush_manifest_publish(&self, elapsed: Duration) {
        record_duration(
            &self.flush_manifest_publish_us,
            &self.flush_manifest_publish_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_flush_manifest_cleanup(&self, elapsed: Duration) {
        record_duration(
            &self.flush_manifest_cleanup_us,
            &self.flush_manifest_cleanup_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_flush_publish_barrier_wait(&self, elapsed: Duration) {
        record_duration(
            &self.flush_publish_barrier_wait_us,
            &self.flush_publish_barrier_wait_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_flush_install(&self, elapsed: Duration) {
        record_duration(&self.flush_install_us, &self.flush_install_max_us, elapsed);
    }

    pub(crate) fn record_flush_reclaim(&self, elapsed: Duration) {
        record_duration(&self.flush_reclaim_us, &self.flush_reclaim_max_us, elapsed);
    }

    pub(crate) fn record_flush_reclaim_pages(
        &self,
        budget: usize,
        selected: usize,
        reclaimed: usize,
        blocked: usize,
    ) {
        self.flush_reclaim_budget_pages
            .fetch_add(budget as u64, Ordering::Relaxed);
        self.flush_reclaim_selected_pages
            .fetch_add(selected as u64, Ordering::Relaxed);
        self.flush_reclaim_reclaimed_pages
            .fetch_add(reclaimed as u64, Ordering::Relaxed);
        self.flush_reclaim_blocked_pages
            .fetch_add(blocked as u64, Ordering::Relaxed);
    }

    /// One background reclaim cycle completed. `selected` /
    /// `reclaimed` are the counts returned by the page store;
    /// `elapsed` is the wall-time of the worker iteration. Tracks
    /// the cost we moved off the `flush_with_gate` critical path
    /// — `async_reclaim_cycle_max_us` is what `flush_reclaim_max_us`
    /// used to be, just on a background thread.
    pub(crate) fn record_async_reclaim_cycle(
        &self,
        selected: usize,
        reclaimed: usize,
        elapsed: Duration,
    ) {
        self.async_reclaim_cycles.fetch_add(1, Ordering::Relaxed);
        self.async_reclaim_selected_pages
            .fetch_add(selected as u64, Ordering::Relaxed);
        self.async_reclaim_reclaimed_pages
            .fetch_add(reclaimed as u64, Ordering::Relaxed);
        record_duration(
            &self.async_reclaim_cycle_us,
            &self.async_reclaim_cycle_max_us,
            elapsed,
        );
    }

    /// One lineage-GC head-advance plan succeeded: the volume's head
    /// dead-list segment was fully unpinned + rc==0, so it advances and
    /// surfaces `dead_pbas` FreePbas.
    pub(crate) fn record_lineage_gc_head_advanced(&self, dead_pbas: usize) {
        self.lineage_gc_head_advanced
            .fetch_add(1, Ordering::Relaxed);
        self.lineage_gc_head_dead_pbas
            .fetch_add(dead_pbas as u64, Ordering::Relaxed);
    }

    /// A head-advance plan bailed because a record is pinned by an active
    /// snapshot. The whole segment stays intact until the snapshot drops.
    pub(crate) fn record_lineage_gc_head_skipped_snap(&self) {
        self.lineage_gc_head_skipped_snap
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A head-advance plan bailed because a record is pinned by a clone
    /// descendant's branch point.
    pub(crate) fn record_lineage_gc_head_skipped_descendant(&self) {
        self.lineage_gc_head_skipped_descendant
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A head-advance plan bailed because a record's PBA still has
    /// refcount > 0. `blocked_rc0_pbas` is the number of *other* records
    /// in the same segment that were rc==0 — freeable, but stuck behind
    /// the rc>0 sibling because the bail leaves the whole segment intact.
    /// Under dedup this is the dominant reclaim-debt source.
    pub(crate) fn record_lineage_gc_head_skipped_rc(&self, blocked_rc0_pbas: usize) {
        self.lineage_gc_head_skipped_rc
            .fetch_add(1, Ordering::Relaxed);
        self.lineage_gc_head_blocked_rc0_pbas
            .fetch_add(blocked_rc0_pbas as u64, Ordering::Relaxed);
    }

    /// Under `lineage_gc_drop_dedup_shared`, a head-advance dropped one rc>0
    /// (dedup-membership) record so the head could advance past it instead of
    /// bailing the whole segment. The dropped PBA's reclaim is owned by the
    /// client's dedup orphan-reclaim path.
    pub(crate) fn record_lineage_gc_head_dropped_dedup_shared(&self) {
        self.lineage_gc_head_dropped_dedup_shared
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One L2P buffer compaction cycle completed. `entries` is the
    /// number of `(lba, value, lsn)` tuples drained from the
    /// `draining` slot into the paged radix tree on this shard cycle.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_l2p_buffer_compaction(
        &self,
        entries: usize,
        leaves: usize,
        chunks: usize,
        elapsed: Duration,
        plan: Duration,
        tree_wait: Duration,
        apply: Duration,
        publish: Duration,
        finish: Duration,
    ) {
        self.l2p_buffer_compaction_cycles
            .fetch_add(1, Ordering::Relaxed);
        self.l2p_buffer_compaction_entries
            .fetch_add(entries as u64, Ordering::Relaxed);
        record_duration(
            &self.l2p_buffer_compaction_us,
            &self.l2p_buffer_compaction_max_us,
            elapsed,
        );
        self.l2p_buffer_compaction_leaves
            .fetch_add(leaves as u64, Ordering::Relaxed);
        self.l2p_buffer_compaction_chunks
            .fetch_add(chunks as u64, Ordering::Relaxed);
        record_duration(
            &self.l2p_buffer_compaction_plan_us,
            &self.l2p_buffer_compaction_plan_max_us,
            plan,
        );
        record_duration(
            &self.l2p_buffer_compaction_tree_wait_us,
            &self.l2p_buffer_compaction_tree_wait_max_us,
            tree_wait,
        );
        record_duration(
            &self.l2p_buffer_compaction_apply_us,
            &self.l2p_buffer_compaction_apply_max_us,
            apply,
        );
        record_duration(
            &self.l2p_buffer_compaction_publish_us,
            &self.l2p_buffer_compaction_publish_max_us,
            publish,
        );
        record_duration(
            &self.l2p_buffer_compaction_finish_us,
            &self.l2p_buffer_compaction_finish_max_us,
            finish,
        );
    }

    pub(crate) fn record_l2p_prefold(
        &self,
        result: &crate::error::Result<bool>,
        elapsed: Duration,
    ) {
        self.l2p_prefold_attempts.fetch_add(1, Ordering::Relaxed);
        match result {
            Ok(true) => self.l2p_prefold_completed.fetch_add(1, Ordering::Relaxed),
            Ok(false) => self.l2p_prefold_skipped.fetch_add(1, Ordering::Relaxed),
            Err(_) => self.l2p_prefold_errors.fetch_add(1, Ordering::Relaxed),
        };
        record_duration(&self.l2p_prefold_us, &self.l2p_prefold_max_us, elapsed);
    }

    pub(crate) fn record_l2p_prefold_wait(&self, elapsed: Duration) {
        record_duration(
            &self.l2p_prefold_wait_us,
            &self.l2p_prefold_wait_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_l2p_buffer_lookup_hit(&self) {
        self.l2p_buffer_lookup_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_l2p_buffer_lookup_miss(&self) {
        self.l2p_buffer_lookup_misses_to_tree
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One batch's worth of [`Self::record_l2p_buffer_lookup_hit`] /
    /// [`Self::record_l2p_buffer_lookup_miss`]; a zero count is not written.
    pub(crate) fn record_l2p_buffer_lookups(&self, hits: u64, misses: u64) {
        if hits != 0 {
            self.l2p_buffer_lookup_hits
                .fetch_add(hits, Ordering::Relaxed);
        }
        if misses != 0 {
            self.l2p_buffer_lookup_misses_to_tree
                .fetch_add(misses, Ordering::Relaxed);
        }
    }

    /// One refcount drainer cycle completed. `entries`/`pages` are the
    /// drained delta entries and the sealed pages produced; `elapsed`
    /// is the cycle wall-time; `overlay_size` is the post-publish
    /// overlay size for the high-water mark.
    pub(crate) fn record_rc_drainer_cycle(
        &self,
        entries: usize,
        pages: usize,
        elapsed: Duration,
        overlay_size: usize,
    ) {
        self.rc_drainer_cycles.fetch_add(1, Ordering::Relaxed);
        self.rc_drainer_drained_entries
            .fetch_add(entries as u64, Ordering::Relaxed);
        self.rc_drainer_pages_built
            .fetch_add(pages as u64, Ordering::Relaxed);
        record_duration(
            &self.rc_drainer_cycle_us,
            &self.rc_drainer_cycle_max_us,
            elapsed,
        );
        fetch_max(&self.rc_drainer_overlay_size_max_pages, overlay_size as u64);
    }

    pub(crate) fn record_rc_drainer_checkpoint_wait(&self, elapsed: Duration) {
        record_duration(
            &self.rc_drainer_checkpoint_wait_us,
            &self.rc_drainer_checkpoint_wait_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_rc_drainer_pool_refill(&self) {
        self.rc_drainer_pool_refills.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_rc_drainer_wake(&self) {
        self.rc_drainer_wakes.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_rc_drainer_preempt(&self) {
        self.rc_drainer_preempts.fetch_add(1, Ordering::Relaxed);
    }

    // --- async dedup-index drainer (mirrors rc_drainer_*) ---

    pub(crate) fn record_dedup_drainer_cycle(&self, entries: usize, elapsed: Duration) {
        self.dedup_drainer_cycles.fetch_add(1, Ordering::Relaxed);
        self.dedup_drainer_drained_entries
            .fetch_add(entries as u64, Ordering::Relaxed);
        record_duration(
            &self.dedup_drainer_cycle_us,
            &self.dedup_drainer_cycle_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_dedup_drainer_wake(&self) {
        self.dedup_drainer_wakes.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_dedup_drainer_preempt(&self) {
        self.dedup_drainer_preempts.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_dedup_drainer_checkpoint_wait(&self, elapsed: Duration) {
        record_duration(
            &self.dedup_drainer_checkpoint_wait_us,
            &self.dedup_drainer_checkpoint_wait_max_us,
            elapsed,
        );
    }

    pub(crate) fn record_dedup_drainer_staged_active(&self, total_active: usize) {
        fetch_max(&self.dedup_drainer_staged_active_max, total_active as u64);
    }

    pub(crate) fn record_dedup_drainer_backpressure_drain(&self) {
        self.dedup_drainer_backpressure_drains
            .fetch_add(1, Ordering::Relaxed);
    }
}

fn unix_micros() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros()
        .min(u128::from(u64::MAX)) as u64
}
