use super::*;
use std::sync::atomic::Ordering;

impl PageStore {
    /// Free `count` pages starting at `start`, stamping each with
    /// `generation`. Pages rejoin the single-page free list individually.
    /// Convenience wrapper over [`free`]; fails as soon as any page id
    /// falls outside the allowed range.
    pub fn free_run(&self, start: PageId, count: u32, generation: Lsn) -> Result<()> {
        let page_ids: Vec<PageId> = (start..start + count as u64).collect();
        self.free_many(&page_ids, generation)
    }

    /// Mark `page_id` as free. The physical Free-stamp + hole-punch (of a
    /// file) + free-list push is **deferred** until [`try_reclaim`] runs and
    /// observes that no live reader could still walk the page (see
    /// [`crate::epoch`] for the safety proof). The on-disk bytes stay
    /// the page's old (still-valid) content during the deferred window,
    /// so a stale L2P reader that falls through page-cache to disk
    /// keeps decoding correctly. `generation` is recorded with the
    /// deferred entry and stamped onto the Free page at reclaim time.
    ///
    /// Refuses to free reserved pages (manifest slots) or pages outside
    /// the current high-water range.
    pub fn free(&self, page_id: PageId, generation: Lsn) -> Result<()> {
        self.free_many(&[page_id], generation)
    }

    /// Batch form of [`free`]. All pages are tagged with one epoch and
    /// inserted under one deferred-free lock acquisition; this keeps
    /// checkpoint install from paying per-page lock/epoch overhead when a
    /// dirty shard retires tens of thousands of pages at once.
    pub fn free_many(&self, page_ids: &[PageId], generation: Lsn) -> Result<()> {
        if page_ids.is_empty() {
            return Ok(());
        }
        {
            let inner = self.inner.lock();
            for &page_id in page_ids {
                if page_id < FIRST_DATA_PAGE {
                    return Err(MetaDbError::InvalidArgument(format!(
                        "page {page_id} is reserved (manifest slot)",
                    )));
                }
                if page_id >= inner.high_water {
                    return Err(MetaDbError::PageOutOfRange(page_id));
                }
            }
        }

        let mut sorted = page_ids.to_vec();
        sorted.sort_unstable();
        if let Some(duplicate) = sorted.windows(2).find_map(|pair| {
            if pair[0] == pair[1] {
                Some(pair[0])
            } else {
                None
            }
        }) {
            return Err(MetaDbError::Corruption(format!(
                "page_store: duplicate free of page {duplicate} in one batch",
            )));
        }

        // Tag with the pre-bump epoch and bump global so any reader
        // pinning after this call observes G_pin > tag.
        let tag = self.epoch.advance();
        let mut deferred = self.deferred_free.lock();
        for &page_id in &sorted {
            if deferred.contains_key(&page_id) {
                return Err(MetaDbError::Corruption(format!(
                    "page_store: double free of page {page_id} (already pending reclaim)",
                )));
            }
        }
        for page_id in sorted {
            deferred.insert(
                page_id,
                DeferredFree {
                    epoch: tag,
                    generation,
                    in_flight: false,
                    idempotent: false,
                },
            );
            self.deferred_free_pages.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Hold `pages` back until [`Self::free_parked`], and let every manifest
    /// written from now on record them free. The caller guarantees that none of
    /// those manifests references them.
    pub(crate) fn park(&self, pages: &PageSet) {
        self.parked.lock().union_with(pages);
    }

    /// `pages` are about to be referenced by a manifest. Whoever forgets this has a
    /// crash after that manifest free pages in use.
    pub(crate) fn unpark(&self, pages: &PageSet) {
        self.parked.lock().subtract(pages);
    }

    /// [`Self::park`] for a few.
    pub(crate) fn park_each(&self, pages: impl IntoIterator<Item = PageId>) {
        self.parked.lock().extend(pages);
    }

    /// [`Self::unpark`] for a few.
    pub(crate) fn unpark_each(&self, pages: impl IntoIterator<Item = PageId>) {
        let mut parked = self.parked.lock();
        for pid in pages {
            parked.remove(pid);
        }
    }

    /// [`Self::free_many`] for parked pages. On error none of them is freed and
    /// none stays parked: they leak, also across a restart.
    pub(crate) fn free_parked(&self, page_ids: &[PageId], generation: Lsn) -> Result<()> {
        let mut parked = self.parked.lock();
        let freed = self.free_many(page_ids, generation);
        for &pid in page_ids {
            parked.remove(pid);
        }
        freed
    }

    /// Idempotent version of [`free`]. If `page_id` is already pending
    /// reclaim, or is already on disk as a `Free` / zero page, no work
    /// is queued and `Ok(false)` is returned. Otherwise the deferred
    /// entry is recorded and `Ok(true)` is returned.
    ///
    /// For paths that may re-run against pages a crashed predecessor already
    /// freed. Cross-process
    /// correctness comes from [`open`] rebuilding `free_list` by scanning
    /// Free-typed pages, so each Free page ends up on the list exactly
    /// once regardless of how many times this was called before the
    /// crash.
    pub fn free_idempotent(&self, page_id: PageId, generation: Lsn) -> Result<bool> {
        if page_id < FIRST_DATA_PAGE {
            return Err(MetaDbError::InvalidArgument(format!(
                "page {page_id} is reserved (manifest slot)",
            )));
        }
        self.check_in_range(page_id)?;
        // Disk Free / zero check: a crash + replay path may already have
        // physically freed this pid in an earlier attempt.
        if self.device.needs_free_stamps()
            && let Ok(existing) = self.device.read_page_unchecked(page_id)
        {
            if is_zero_page(&existing) {
                return Ok(false);
            }
            if let Ok(h) = existing.header() {
                if h.page_type == PageType::Free {
                    return Ok(false);
                }
            }
        }
        let tag = self.epoch.advance();
        let mut deferred = self.deferred_free.lock();
        if deferred.contains_key(&page_id) || self.is_on_free_list(page_id) {
            return Ok(false);
        }
        deferred.insert(
            page_id,
            DeferredFree {
                epoch: tag,
                generation,
                in_flight: false,
                idempotent: true,
            },
        );
        self.deferred_free_pages.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    /// Drain every deferred-free entry whose tag is below the smallest
    /// active reader pin, physically free those pids (Free-stamp +
    /// hole-punch + free-list push), and return the list of reclaimed
    /// pids so the caller can invalidate any stale page-cache entries.
    ///
    /// Idempotent and lock-free relative to readers: callers that hold
    /// no apply-side guard may invoke this from a background sweeper.
    pub fn try_reclaim(&self) -> Result<ReclaimOutcome> {
        self.try_reclaim_limit(usize::MAX)
    }

    /// Budgeted variant of [`try_reclaim`]. Reclaims at most `max_pages`
    /// safe entries so latency-sensitive callers can make progress
    /// without turning one checkpoint into an unbounded free storm.
    pub fn try_reclaim_limit(&self, max_pages: usize) -> Result<ReclaimOutcome> {
        self.try_reclaim_limit_with_priority(max_pages, crate::io_submitter::IoPriority::Sync)
    }

    pub(crate) fn try_reclaim_limit_background(&self, max_pages: usize) -> Result<ReclaimOutcome> {
        self.try_reclaim_limit_with_priority(max_pages, crate::io_submitter::IoPriority::Background)
    }

    fn try_reclaim_limit_with_priority(
        &self,
        max_pages: usize,
        priority: crate::io_submitter::IoPriority,
    ) -> Result<ReclaimOutcome> {
        if max_pages == 0 {
            return Ok(ReclaimOutcome::default());
        }
        let safe_below = self.epoch.min_active_pin();
        let mut deferred = self.deferred_free.lock();
        if deferred.is_empty() {
            return Ok(ReclaimOutcome {
                safe_below,
                ..ReclaimOutcome::default()
            });
        }
        let selected: Vec<(PageId, DeferredFree)> = deferred
            .iter()
            .filter_map(|(pid, entry)| {
                if entry.epoch < safe_below && !entry.in_flight {
                    Some((*pid, *entry))
                } else {
                    None
                }
            })
            .take(max_pages)
            .collect();
        for (pid, _) in &selected {
            if let Some(entry) = deferred.get_mut(pid) {
                entry.in_flight = true;
            }
        }
        drop(deferred);

        let reclaimed = match self.reclaim_sorted_runs(&selected, priority) {
            Ok(reclaimed) => reclaimed,
            Err(err) => {
                let mut deferred = self.deferred_free.lock();
                for (pid, selected) in &selected {
                    // Some may be done, and freed once more by who took them since.
                    if let Some(entry) = deferred.get_mut(pid)
                        && entry.epoch == selected.epoch
                    {
                        entry.in_flight = false;
                    }
                }
                return Err(err);
            }
        };
        Ok(ReclaimOutcome {
            safe_below,
            selected: selected.len(),
            reclaimed,
        })
    }

    fn reclaim_sorted_runs(
        &self,
        pages: &[(PageId, DeferredFree)],
        priority: crate::io_submitter::IoPriority,
    ) -> Result<Vec<PageId>> {
        if pages.is_empty() {
            return Ok(Vec::new());
        }

        if self.device.needs_free_stamps() {
            self.stamp_free(pages, priority)?;
        }
        let reclaimed: Vec<PageId> = pages.iter().map(|(pid, _)| *pid).collect();

        for step in reclaimed.chunks(RECLAIM_STEP_PAGES) {
            // Both lists in one step. As soon as it is on the free list somebody can take a
            // page, name it in a manifest and free it. Were it still deferred then, that
            // manifest would record it free, and a restart give a page in use to somebody
            // else; freeing it again would look like a mistake and stop all writes.
            let mut deferred = self.deferred_free.lock();
            let mut inner = self.inner.lock();
            if let Some(pid) = step.iter().find(|&&pid| inner.free.contains(pid)) {
                return Err(MetaDbError::Corruption(format!(
                    "page_store: reclaimed page {pid} is already on the free list",
                )));
            }
            for &pid in step {
                deferred.remove(&pid);
                inner.free.push(pid);
            }
            self.deferred_free_pages
                .fetch_sub(step.len(), Ordering::Relaxed);
            self.free_list_pages
                .store(inner.free.len(), Ordering::Relaxed);
        }
        let mut inner = self.inner.lock();
        self.truncate_free_tail_locked(&mut inner)?;
        self.free_list_pages
            .store(inner.free.len(), Ordering::Relaxed);
        self.high_water_pages
            .store(inner.high_water, Ordering::Relaxed);
        Ok(reclaimed)
    }

    /// Mark the pages free on disk and punch holes.
    fn stamp_free(
        &self,
        pages: &[(PageId, DeferredFree)],
        priority: crate::io_submitter::IoPriority,
    ) -> Result<()> {
        // Coalesce the pid-sorted selection into contiguous runs to decide
        // hole-punch boundaries, while building the flat sealed-page list
        // the device writes (it re-coalesces contiguous ids into WRITEV
        // SQEs internally).
        let mut sealed: Vec<(PageId, Arc<Page>)> = Vec::with_capacity(pages.len());
        let mut punch_jobs: Vec<(PageId, usize)> = Vec::new();

        let mut idx = 0;
        while idx < pages.len() {
            let start = pages[idx].0;
            let mut end = idx + 1;
            while end < pages.len()
                && pages[end].0 == pages[end - 1].0 + 1
                && end - idx < MAX_RECLAIM_RUN_PAGES
            {
                end += 1;
            }

            for (pid, entry) in &pages[idx..end] {
                let mut page = Page::new(PageHeader::new(PageType::Free, entry.generation));
                page.seal_at(*pid, self.seal_epoch());
                sealed.push((*pid, Arc::new(page)));
            }
            let count = end - idx;
            if count >= MIN_PUNCH_HOLE_RUN_PAGES {
                punch_jobs.push((start, count));
            }
            idx = end;
        }

        // Free-stamp via the device (parallel Free-stamp WRITEV through the
        // submitters, or pwrite fallback). The old serial
        // `write_page_run_bytes` loop was the dominant cost (39 s
        // `flush_reclaim_max_us` on nvme-box) when the backlog exceeded
        // ~1M pages. Route straight to the device (not the metric-recording
        // PageStore wrapper) so these background Free-stamps don't pollute the
        // foreground `meta_io_write` latency/batch gauges — matching the
        // pre-refactor io_uring reclaim path, which recorded nothing.
        self.device
            .write_sealed_page_runs(sealed, IoLaneClass::L2p, priority)?;

        // punch_hole sweep for runs large enough to reclaim physical
        // space.
        for (start, count) in punch_jobs {
            self.device.punch_run(start, count)?;
        }
        Ok(())
    }

    fn truncate_free_tail_locked(&self, inner: &mut Inner) -> Result<()> {
        let high_water = inner.free.cut_tail(inner.high_water);
        if high_water < inner.high_water {
            inner.high_water = high_water;
            self.device.truncate_to(high_water)?;
        }
        Ok(())
    }
}
