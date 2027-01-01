use super::*;
use std::sync::atomic::Ordering;

impl PageStore {
    /// Allocate a fresh page id. The on-disk content is not initialized — the
    /// caller is expected to write a sealed page at the returned id. Whoever
    /// needs several pages for one write takes them with
    /// [`allocate_batch`](Self::allocate_batch), which keeps them together.
    pub fn allocate(&self) -> Result<PageId> {
        Ok(self.allocate_batch(1)?[0])
    }

    /// Allocate a contiguous run of `count` page ids.
    ///
    /// Reuses a run of free pages if there is one, else advances the
    /// high-water mark.
    pub fn allocate_run(&self, count: usize) -> Result<PageId> {
        if count == 0 {
            return Err(MetaDbError::InvalidArgument(
                "allocate_run requires count > 0".into(),
            ));
        }
        let count_usize = count;
        let count = u64::try_from(count)
            .map_err(|_| MetaDbError::InvalidArgument("page run too large".into()))?;
        let mut inner = self.inner.lock();
        if let Some(start) = inner.free.take_run(count_usize) {
            self.free_list_pages
                .fetch_sub(count_usize, Ordering::Relaxed);
            return Ok(start);
        }
        let start = inner.high_water;
        let new_high = inner
            .high_water
            .checked_add(count)
            .ok_or(MetaDbError::OutOfSpace)?;
        self.device.ensure_covers(new_high)?;
        inner.high_water = new_high;
        inner.free.grow(new_high);
        self.high_water_pages.store(new_high, Ordering::Relaxed);
        Ok(start)
    }

    /// Append `count` fresh page ids at the frontier, **bypassing the free
    /// list** (unlike [`allocate`](Self::allocate) / [`allocate_batch`], which
    /// pop reusable interior pages first). Used to reserve the persisted
    /// free-list bitmap chain: that chain's bytes are built from a free-list
    /// snapshot taken after this call, so the allocation must not itself
    /// add/remove any free-list entry. Returns the appended ids in ascending
    /// order. Bumps `high_water` by exactly `count`.
    pub fn allocate_frontier_pages(&self, count: usize) -> Result<Vec<PageId>> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let count_u64 = u64::try_from(count)
            .map_err(|_| MetaDbError::InvalidArgument("page run too large".into()))?;
        let mut inner = self.inner.lock();
        let start = inner.high_water;
        let new_high = start
            .checked_add(count_u64)
            .ok_or(MetaDbError::OutOfSpace)?;
        self.device.ensure_covers(new_high)?;
        inner.high_water = new_high;
        inner.free.grow(new_high);
        self.high_water_pages.store(new_high, Ordering::Relaxed);
        Ok((start..new_high).collect())
    }

    /// Allocate `count` page ids that are next to each other as far as
    /// possible, for a caller that writes them together.
    ///
    /// Unlike [`allocate_run`](Self::allocate_run), this does not require
    /// them to be contiguous: that would strand fragmented reclaimed pages and
    /// keep pushing the high-water mark forward under random-write workloads.
    ///
    /// The returned vector is ordered as a stack for callers that consume it
    /// with `pop()`, lowest id on top.
    pub fn allocate_batch(&self, count: usize) -> Result<Vec<PageId>> {
        if count == 0 {
            return Err(MetaDbError::InvalidArgument(
                "allocate_batch requires count > 0".into(),
            ));
        }
        let mut inner = self.inner.lock();
        let reuse = if self.prefers_new_space(&inner, count) {
            0
        } else {
            count.min(inner.free.len())
        };
        let missing = (count - reuse) as u64;
        let start = inner.high_water;
        let new_high = start
            .checked_add(missing)
            .ok_or(MetaDbError::OutOfSpace)?;
        let mut pages = Vec::with_capacity(count);
        if missing > 0 {
            // First of all: an error must not lose pages taken already.
            self.device.ensure_covers(new_high)?;
        }
        inner.free.take(reuse, &mut pages);
        self.free_list_pages.fetch_sub(reuse, Ordering::Relaxed);
        if missing > 0 {
            inner.high_water = new_high;
            inner.free.grow(new_high);
            self.high_water_pages.store(new_high, Ordering::Relaxed);
            pages.extend(start..new_high);
        }
        pages.reverse();
        Ok(pages)
    }

    /// [`allocate_batch`](Self::allocate_batch) of parked pages, for whoever cannot say
    /// yet which manifest will name them. In one step: a manifest written in between
    /// would count them as used.
    pub(crate) fn allocate_parked_batch(&self, count: usize) -> Result<Vec<PageId>> {
        let mut parked = self.parked.lock();
        let pages = self.allocate_batch(count)?;
        parked.extend(pages.iter().copied());
        Ok(pages)
    }

    /// The same for [`allocate_run`](Self::allocate_run).
    pub(crate) fn allocate_parked_run(&self, count: usize) -> Result<PageId> {
        let mut parked = self.parked.lock();
        let start = self.allocate_run(count)?;
        parked.extend(start..start + count as u64);
        Ok(start)
    }

    /// Whether `count` pages should come from above the high-water mark although
    /// there are free ones below, because those are scattered. Only on a device,
    /// whose space is there anyway, and only so far that the free pages are
    /// half of all: by the time a round over them is through, most pages
    /// written in the last one are free again. The saved bitmap grows with the
    /// mark, and the end stays free for what cannot be scattered.
    fn prefers_new_space(&self, inner: &Inner, count: usize) -> bool {
        let Some(capacity) = self.device.capacity_pages() else {
            return false;
        };
        if inner.free.has_whole_words() {
            return false;
        }
        let used = inner.high_water - inner.free.len() as u64;
        let limit = (2 * used).max(capacity / 4).min(capacity - capacity / 32);
        inner.high_water.saturating_add(count as u64) <= limit
    }
}
