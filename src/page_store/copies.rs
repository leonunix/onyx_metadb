//! Pages on a device that keeps several copies of each, see [`crate::copies`].
//!
//! A page that does not verify is taken from another copy, and the damaged one is
//! overwritten with it. A copy that is whole but older than the others, because a
//! write never arrived, no read can notice: [`PageStore::check_pages`] does, which
//! compares the copies of everything.
//!
//! Which of two whole pages is the right one tell their seals, see
//! [`Page::seal_at`]. If they do not, nothing is changed, and it is reported.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use super::*;
use crate::copies::MAX_SETTLE_BYTES;
use crate::page::{Seals, is_zero};
use crate::types::{MANIFEST_PAGE_A, MANIFEST_PAGE_B};

/// Pages that are compared at once. Writes to them wait meanwhile.
const CHECK_PAGES: u64 = 64;
/// Lines in the log about damaged pages, per [`LOG_EVERY`].
const LOG_LINES: u32 = 20;
const LOG_EVERY: Duration = Duration::from_secs(60);

pub(super) struct Copies {
    seals: RwLock<Seals>,
    repaired: AtomicU64,
    /// Something was overwritten that a crash could still bring back.
    unsynced: AtomicBool,
    /// Pages found damaged in every copy.
    bad: Mutex<BTreeSet<PageId>>,
    /// The same for records of the lifecycle journal.
    bad_records: AtomicUsize,
    log: Mutex<LogLimit>,
    published: Mutex<Option<Arc<Published>>>,
    accept_loss: AtomicBool,
}

impl Default for Copies {
    fn default() -> Self {
        Self {
            // As if the first manifest was still to come, until one is found.
            seals: RwLock::new(Seals { epoch: 1, since: 1 }),
            repaired: AtomicU64::new(0),
            unsynced: AtomicBool::new(false),
            bad: Mutex::default(),
            bad_records: AtomicUsize::new(0),
            log: Mutex::default(),
            published: Mutex::default(),
            accept_loss: AtomicBool::new(false),
        }
    }
}

/// The pages that the newest manifest uses.
pub(crate) struct Published {
    high_water: u64,
    /// A bit per page from [`FIRST_DATA_PAGE`] on.
    unused: Vec<u8>,
}

impl Published {
    /// `free`: the bitmap that is saved with the manifest. `unwritten`: pages that
    /// are not free, but have nothing in them yet.
    pub(crate) fn new(
        high_water: u64,
        free: Vec<u8>,
        unwritten: impl IntoIterator<Item = PageId>,
    ) -> Self {
        let mut unused = free;
        for page_id in unwritten {
            let bit = (page_id - FIRST_DATA_PAGE) as usize;
            if let Some(byte) = unused.get_mut(bit / 8) {
                *byte |= 1 << (bit % 8);
            }
        }
        Self { high_water, unused }
    }

    fn uses(&self, page_id: PageId) -> bool {
        // The manifest slots are in front of what the bitmap covers.
        let Some(bit) = page_id.checked_sub(FIRST_DATA_PAGE) else {
            return true;
        };
        let byte = self.unused.get(bit as usize / 8);
        page_id < self.high_water && byte.is_some_and(|byte| byte & (1 << (bit % 8)) == 0)
    }
}

#[derive(Default)]
struct LogLimit {
    since: Option<Instant>,
    lines: u32,
    left_out: u64,
}

impl LogLimit {
    /// Whether another line may be written; how many were not before it.
    fn line(&mut self) -> Option<u64> {
        if self.since.is_none_or(|since| since.elapsed() >= LOG_EVERY) {
            self.since = Some(Instant::now());
            self.lines = 0;
        }
        if self.lines == LOG_LINES {
            self.left_out += 1;
            return None;
        }
        self.lines += 1;
        Some(std::mem::take(&mut self.left_out))
    }
}

/// What the copies of a page are.
enum Found {
    /// All of them this page, now or already before.
    Page { page: Page, repaired: bool },
    /// Whole, but different, and nothing says which one is right.
    Differ,
    Damaged,
    /// All zeros in a copy at least, and nothing like a page in any: not used yet,
    /// and if one copy is damaged that does not matter.
    Unwritten,
    /// There is only one.
    NoCopies,
}

/// Result of [`PageStore::check_pages`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PageCheck {
    /// Pages looked at.
    pub checked: u64,
    /// Pages and journal records of which a copy was damaged, unreadable or out of
    /// date, and was overwritten with a good one.
    pub repaired: u64,
    /// Pages in use that nothing was written to yet.
    pub unwritten: u64,
    /// Pages without a good copy, or with several that differ and do not tell which
    /// one is right. The log says which.
    pub bad: Vec<PageId>,
    /// Records of the lifecycle journal without a good copy, by their number.
    pub bad_journal_records: Vec<u64>,
    /// Where to go on. `None`: that was the last page.
    pub next: Option<PageId>,
}

impl PageStore {
    /// Number of the manifest that is published next. Every page is sealed with
    /// it, after its place was allocated: [`Page::seal_at`].
    pub fn seal_epoch(&self) -> u64 {
        self.seals().epoch
    }

    pub(crate) fn seals(&self) -> Seals {
        *self.copies.seals.read()
    }

    /// Manifest `published` is the newest there is. `since`: see [`Seals`], if that
    /// is not known yet.
    pub(crate) fn begin_seal_epoch(&self, published: u64, since: Option<u64>) {
        let mut seals = self.copies.seals.write();
        if published >= seals.epoch {
            seals.epoch = published + 1;
            seals.since = since.unwrap_or(seals.since);
        }
    }

    /// Open the database although what it said last may be lost:
    /// [`Config::accept_metadata_loss`](crate::Config::accept_metadata_loss).
    pub(crate) fn accept_loss(&self, accept: bool) {
        self.copies.accept_loss.store(accept, Ordering::Relaxed);
    }

    /// Whether to refuse a state that may not be the newest. With one copy only a
    /// torn write cannot be told from damage, so there the older one is taken.
    pub(crate) fn refuses_loss(&self) -> bool {
        self.has_copies() && !self.copies.accept_loss.load(Ordering::Relaxed)
    }

    /// Whether a page that is damaged can have a good copy.
    pub(crate) fn has_copies(&self) -> bool {
        self.device.copies() > 1
    }

    pub(crate) fn set_published(&self, published: Published) {
        *self.copies.published.lock() = Some(Arc::new(published));
    }

    /// Pages and journal records of which a copy was damaged and overwritten with a
    /// good one, since the start.
    pub fn pages_repaired(&self) -> u64 {
        self.copies.repaired.load(Ordering::Relaxed)
    }

    /// Pages and journal records known to have no good copy.
    pub fn pages_bad(&self) -> usize {
        self.copies.bad.lock().len() + self.copies.bad_records.load(Ordering::Relaxed)
    }

    /// The journal was looked at: that many records were repaired, those are bad.
    pub(crate) fn note_journal(&self, repaired: u64, bad: &[u64]) {
        if repaired > 0 {
            self.copies.repaired.fetch_add(repaired, Ordering::Relaxed);
            tracing::warn!(
                records = repaired,
                "metadb: a copy of lifecycle journal records was damaged, overwritten with the \
                 good one"
            );
        }
        let known = self.copies.bad_records.swap(bad.len(), Ordering::Relaxed);
        if bad.len() > known {
            tracing::error!(records = ?bad, "metadb: lifecycle journal damaged in all copies");
        }
    }

    /// `read` of `page_id`, from another copy if that is damaged.
    pub(super) fn or_another_copy(&self, page_id: PageId, read: Result<Page>) -> Result<Page> {
        let error = match read {
            Ok(page) => return Ok(page),
            Err(error) => error,
        };
        if !is_damage(&error) {
            return Err(error);
        }
        match self.settle(page_id, false) {
            Ok(Found::Page { page, .. }) => Ok(page),
            // Also if nothing was written to it: then whoever wants it is wrong.
            Ok(_) => {
                self.note_bad(page_id, "no copy of it is good");
                Err(error)
            }
            Err(other) => {
                tracing::warn!(page_id, %other, "metadb: cannot read the other copies of a damaged page");
                Err(error)
            }
        }
    }

    /// Make the copies of a page the same. `after_crash`: that they differ is
    /// normal then, and if they do not tell which is newer either one will do.
    fn settle(&self, page_id: PageId, after_crash: bool) -> Result<Found> {
        self.settle_by(page_id, after_crash, &mut |copies| {
            self.seals().newest_copy(page_id, copies)
        })
    }

    /// The manifest in `slot`, the newest that a copy has. `Err`: what a copy that
    /// is not whole says its number is, `None` if there never was one.
    pub(crate) fn settle_manifest_slot(
        &self,
        slot: PageId,
    ) -> Result<std::result::Result<(u64, Page), Option<u64>>> {
        let number = |copy: &[u8]| {
            let page = page_of(copy);
            let header = page.header().ok().filter(|h| h.page_type == PageType::Manifest);
            let is_whole = page.is_manifest_of(slot);
            header.map(|header| (header.generation, is_whole))
        };
        let mut lost = None;
        let mut newest = |copies: &[&[u8]]| {
            let numbers: Vec<_> = copies.iter().map(|copy| number(copy)).collect();
            let whole = |i: &usize| matches!(numbers[*i], Some((_, true)));
            let newest = (0..copies.len()).filter(whole).max_by_key(|&i| numbers[i]);
            let written = copies.iter().any(|copy| !is_zero(copy));
            let claims = numbers.iter().map(|number| number.map_or(u64::MAX, |(n, _)| n));
            lost = (newest.is_none() && written).then(|| claims.max().unwrap_or(u64::MAX));
            newest.map(|i| (i, true))
        };
        let page = match self.settle_by(slot, true, &mut newest)? {
            Found::Page { page, .. } => page,
            Found::NoCopies => {
                let page = self.read_page_unchecked(slot)?;
                newest(&[page.bytes()]);
                page
            }
            _ => return Ok(Err(lost)),
        };
        Ok(match lost {
            None if !is_zero(page.bytes()) => Ok((page.generation(), page)),
            lost => Err(lost),
        })
    }

    fn settle_by(
        &self,
        page_id: PageId,
        after_crash: bool,
        newest_copy: &mut dyn FnMut(&[&[u8]]) -> Option<(usize, bool)>,
    ) -> Result<Found> {
        let mut found = Found::NoCopies;
        let mut damaged = false;
        let settled = self.overwrite(page_id, 1, &mut |copies| {
            let seals = self.seals();
            let is_damaged = |copy: &&[u8]| !is_zero(copy) && seals.verify(copy, page_id).is_err();
            damaged = copies.iter().any(is_damaged);
            match newest_copy(copies) {
                Some((newest, sure)) if sure || after_crash => return Some(newest),
                Some(_) => found = Found::Differ,
                None if seals.is_unwritten(page_id, copies) => found = Found::Unwritten,
                None => found = Found::Damaged,
            }
            None
        })?;
        let Some(settled) = settled else {
            return Ok(found);
        };
        let repaired = settled.rewritten > 0 && (damaged || !after_crash);
        if repaired {
            self.note_repaired(page_id, damaged);
        }
        let page = page_of(&settled.data);
        Ok(Found::Page { page, repaired })
    }

    /// [`PageDevice::settle_copies`], and remember that it is not synced.
    fn overwrite(
        &self,
        start: PageId,
        pages: usize,
        choose: &mut ChooseCopy<'_>,
    ) -> Result<Option<Settled>> {
        let settled = self.device.settle_copies(start, pages, choose)?;
        if settled.as_ref().is_some_and(|settled| settled.rewritten > 0) {
            self.copies.unsynced.store(true, Ordering::Release);
        }
        Ok(settled)
    }

    /// [`Self::read_page_unchecked`], but what a good copy has if there is one, and
    /// zeros if nothing was written there yet.
    pub(crate) fn read_page_of_any_copy(&self, page_id: PageId) -> Result<Page> {
        let page = self.read_page_unchecked(page_id)?;
        if !self.has_copies() || self.seals().verify(page.bytes(), page_id).is_ok() {
            return Ok(page);
        }
        Ok(match self.settle(page_id, false)? {
            Found::Page { page, .. } => page,
            Found::Unwritten => Page::zeroed(),
            Found::Differ | Found::Damaged | Found::NoCopies => page,
        })
    }

    fn note_repaired(&self, page_id: PageId, damaged: bool) {
        self.copies.repaired.fetch_add(1, Ordering::Relaxed);
        self.copies.bad.lock().remove(&page_id);
        if let Some(left_out) = self.copies.log.lock().line() {
            let was = if damaged { "damaged" } else { "out of date" };
            tracing::warn!(
                page_id,
                left_out,
                "metadb: a copy of a page was {was}, overwritten with the good one"
            );
        }
    }

    fn note_bad(&self, page_id: PageId, why: &str) {
        if self.copies.bad.lock().insert(page_id)
            && let Some(left_out) = self.copies.log.lock().line()
        {
            tracing::error!(page_id, left_out, "metadb: page damaged, {why}");
        }
    }

    /// Of `count` pages from `start` on those that `wanted` names and that are not
    /// the same whole page in all copies, and how many blocks a disk could not read,
    /// which were written again. `None`: there is only one copy.
    fn unequal(
        &self,
        start: PageId,
        count: u64,
        wanted: &dyn Fn(PageId) -> bool,
    ) -> Result<Option<(Vec<PageId>, u64)>> {
        let mut unequal = None;
        let settled = self.overwrite(start, count as usize, &mut |copies| {
            let seals = self.seals();
            let of = |copy: &[u8], page_id: PageId| {
                let at = (page_id - start) as usize * PAGE_SIZE;
                at..(at + PAGE_SIZE).min(copy.len())
            };
            let is_equal = |&page_id: &PageId| {
                let page = &copies[0][of(copies[0], page_id)];
                copies[1..].iter().all(|copy| &copy[of(copy, page_id)] == page)
                    && seals.verify(page, page_id).is_ok()
            };
            let pages = (start..start + count).filter(|&page_id| wanted(page_id));
            if copies.is_empty() {
                return None;
            }
            unequal = Some(pages.filter(|page_id| !is_equal(page_id)).collect());
            // What a disk could not read is not shown as different.
            copies.iter().all(|copy| copy == &copies[0]).then_some(0)
        })?;
        let unreadable = settled.map_or(0, |settled| settled.rewritten as u64);
        if unreadable > 0 {
            self.copies.repaired.fetch_add(unreadable, Ordering::Relaxed);
            if let Some(left_out) = self.copies.log.lock().line() {
                tracing::warn!(
                    page_id = start,
                    blocks = unreadable,
                    left_out,
                    "metadb: a disk could not read blocks from here on, written again"
                );
            }
        }
        Ok(unequal.map(|unequal| (unequal, unreadable)))
    }

    /// Make the copies of pages the same that are written in place, before anything
    /// in them is used: a crash may have left the newer one in one copy only, and
    /// which copy a read gets changes from one to the next.
    pub(crate) fn settle_after_crash(&self, start: PageId, count: u64) -> Result<()> {
        if !self.has_copies() {
            return Ok(());
        }
        let end = start + count;
        for start in (start..end).step_by(MAX_SETTLE_BYTES / PAGE_SIZE) {
            let count = (end - start).min((MAX_SETTLE_BYTES / PAGE_SIZE) as u64);
            for page_id in self.unequal(start, count, &|_| true)?.unwrap_or_default().0 {
                self.settle(page_id, true)?;
            }
        }
        Ok(())
    }

    /// Compare the copies of the pages that the newest manifest uses, from `from`
    /// on, and repair what is damaged or was never written. Looks at about `budget`
    /// pages; go on with [`PageCheck::next`]. Reads past the caches.
    pub(crate) fn check_pages(&self, from: PageId, budget: usize) -> Result<PageCheck> {
        let published = self.copies.published.lock().clone();
        let published = published.unwrap_or_else(|| {
            // Without a saved bitmap: what is not free now.
            let (high_water, free) = self.snapshot_persistable_free_bitmap(&[]);
            Arc::new(Published::new(high_water, free, []))
        });
        let uses = |page_id: PageId| published.uses(page_id);
        let mut check = PageCheck::default();
        let mut at = from;
        while at < published.high_water && (check.checked as usize) < budget.max(1) {
            let end = (at + CHECK_PAGES).min(published.high_water);
            let mut used = (at..end).filter(|&page_id| uses(page_id));
            at = end;
            let Some(first) = used.next() else {
                continue;
            };
            check.checked += 1 + used.clone().count() as u64;
            let count = used.last().unwrap_or(first) + 1 - first;
            let pages = (first..first + count).filter(|&page_id| uses(page_id));
            match self.unequal(first, count, &uses) {
                Ok(Some((unequal, unreadable))) => {
                    check.repaired += unreadable;
                    for page_id in unequal {
                        self.check_page(page_id, &mut check)?;
                    }
                }
                Ok(None) => {
                    for page_id in pages {
                        self.check_single(page_id, &mut check)?;
                    }
                }
                // There is one among them that no disk can read.
                Err(MetaDbError::Io(_)) if self.is_readable() => {
                    for page_id in pages {
                        self.check_page(page_id, &mut check)?;
                    }
                }
                Err(error) => return Err(error),
            }
        }
        // Also for what was repaired when it was read: if a crash brings that back and
        // then the other copy is damaged, both are.
        if self.copies.unsynced.swap(false, Ordering::AcqRel)
            && let Err(error) = self.sync()
        {
            self.copies.unsynced.store(true, Ordering::Release);
            return Err(error);
        }
        check.next = (at < published.high_water).then_some(at);
        // The rest of that range is good or not in use any more.
        let mut bad = self.copies.bad.lock();
        bad.retain(|page_id| !(from..at).contains(page_id) || check.bad.contains(page_id));
        Ok(check)
    }

    /// Whether the newest manifest uses this page. The others are not compared.
    pub(crate) fn is_published(&self, page_id: PageId) -> bool {
        let published = self.copies.published.lock();
        published.as_ref().is_some_and(|published| published.uses(page_id))
    }

    fn check_page(&self, page_id: PageId, check: &mut PageCheck) -> Result<()> {
        let why = match self.settle(page_id, false) {
            Ok(Found::Page { repaired, .. }) => {
                check.repaired += u64::from(repaired);
                return Ok(());
            }
            Ok(Found::NoCopies) => return self.check_single(page_id, check),
            Ok(Found::Unwritten) => {
                check.unwritten += 1;
                check.repaired += u64::from(self.clear_unwritten(page_id)?);
                return Ok(());
            }
            Ok(Found::Differ) => "its copies are whole but differ, and do not tell which is right",
            Ok(Found::Damaged) => "no copy of it is good",
            Err(MetaDbError::Io(_)) if self.is_readable() => "no disk can read it",
            Err(error) => return Err(error),
        };
        self.note_bad(page_id, why);
        check.bad.push(page_id);
        Ok(())
    }

    /// Zeros in all copies of a page that nothing was written to: once every copy is
    /// damaged nobody can tell that it does not matter.
    fn clear_unwritten(&self, page_id: PageId) -> Result<bool> {
        let settled = self.overwrite(page_id, 1, &mut |copies| {
            let is_unwritten = self.seals().is_unwritten(page_id, copies);
            copies.iter().position(|copy| is_unwritten && is_zero(copy))
        })?;
        let cleared = settled.is_some_and(|settled| settled.rewritten > 0);
        if cleared {
            self.note_repaired(page_id, true);
        }
        Ok(cleared)
    }

    /// Whether it is only some pages that the device cannot read.
    fn is_readable(&self) -> bool {
        let mut slots = [MANIFEST_PAGE_A, MANIFEST_PAGE_B].into_iter();
        slots.any(|slot| self.device.read_page_unchecked(slot).is_ok())
    }

    fn check_single(&self, page_id: PageId, check: &mut PageCheck) -> Result<()> {
        // A page of a file can be written while it is read.
        for _ in 0..3 {
            let page = match self.device.read_page_unchecked(page_id) {
                Err(MetaDbError::Io(_)) if self.is_readable() => break,
                page => page?,
            };
            if is_zero_page(&page) {
                check.unwritten += 1;
                return Ok(());
            }
            if self.seals().verify(page.bytes(), page_id).is_ok() {
                return Ok(());
            }
        }
        self.note_bad(page_id, "and there is no other copy");
        check.bad.push(page_id);
        Ok(())
    }
}

/// Of `count` pages from `start` on those that are free according to all copies: all
/// zeros or stamped [`PageType::Free`]. `None`: there is only one copy.
pub(super) fn free_in_all_copies(
    device: &dyn PageDevice,
    start: PageId,
    count: usize,
) -> Result<Option<Vec<bool>>> {
    let is_free = |copy: &[u8]| {
        is_zero(copy) || page_of(copy).header().is_ok_and(|h| h.page_type == PageType::Free)
    };
    let mut free = None;
    device.settle_copies(start, count, &mut |copies| {
        let of = |i: usize| i * PAGE_SIZE..(i + 1) * PAGE_SIZE;
        if !copies.is_empty() {
            let all = |i| copies.iter().all(|copy| is_free(&copy[of(i)]));
            free = Some((0..count).map(all).collect());
        }
        None
    })?;
    Ok(free)
}

fn page_of(copy: &[u8]) -> Page {
    let mut page = Page::zeroed();
    page.bytes_mut().copy_from_slice(copy);
    page
}

fn is_damage(error: &MetaDbError) -> bool {
    matches!(
        error,
        MetaDbError::PageChecksumMismatch { .. }
            | MetaDbError::PageMagicMismatch { .. }
            | MetaDbError::PageVersionUnsupported { .. }
            | MetaDbError::Corruption(_)
    )
}
