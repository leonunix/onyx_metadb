//! Lightweight epoch-based reader/reclaimer barrier.
//!
//! Replaces the `apply_gate.read()` shortcut on the L2P read path. A
//! reader [`pin`](EpochManager::pin)s for the duration of one tree walk;
//! the reclaimer (`page_store::PageStore::try_reclaim`) holds back any
//! page tagged at an epoch that some still-pinned reader could observe.
//!
//! # Protocol (proof of safety)
//!
//! - Reader: program order is `pin` → `read_view.read()` → walk.
//! - Free: tag = `epoch.advance()` (returns pre-bump value, then bumps
//!   global by 1).
//! - Reclaim safe: `tag < min_active_pin`.
//!
//! Suppose a reader's walk dereferences pid X. Then the view it loaded
//! references X. That view either is the freshest published view (in
//! which case X cannot have been retired yet) or an older one whose
//! superseding publish has not yet happened in real time relative to
//! the reader's `read_view.read()`. In the latter case:
//!
//! ```text
//! reader.pin
//!   < reader.read_view.read()
//!   < apply.publish(V_newer that retires X)
//!   < flush.free(X)  // reads global → tag, then bumps
//! ```
//!
//! `global` only ever increases, so the value the reader saw at `pin`
//! is `≤` the value the freer saw at `free`. That is, `G_pin ≤ tag`.
//! Therefore `min_active_pin ≤ G_pin ≤ tag`, so `tag < min_active_pin`
//! is false and reclaim refuses. Once the reader drops, `min_active_pin`
//! advances and reclaim proceeds.
//!
//! # Slot table
//!
//! Every thread that pins has a slot for its pin epoch, from its first pin to its end: slot
//! lookup is a thread-local compare, so the hot path is one atomic load + one atomic store.
//! Then the slot goes to the next thread. An engine makes and ends threads as long as it runs,
//! some with every volume and every scan, so slots that are not given back run out. The table
//! grows with the number of threads that are there at once.

use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

/// Slots are made that many at a time.
const CHUNK: usize = 1024;
/// More threads than Linux has process ids.
const CHUNKS: usize = (1 << 22) / CHUNK;

/// Sentinel for "slot is not currently pinned." The global epoch starts
/// at 1 so a real pin never collides with this value.
const UNPINNED: u64 = 0;

/// Source of unique manager ids. Used so a thread_local slot cache does
/// not survive across `EpochManager` instances (drop + reuse-of-address
/// would otherwise hand back a stale slot index).
static NEXT_MANAGER_ID: AtomicU64 = AtomicU64::new(1);

/// Coordinates short-lived reader pins against deferred page reclamation.
pub struct EpochManager {
    id: u64,
    global: AtomicU64,
    slots: Arc<Slots>,
    /// The slot of [`Self::hold`].
    held: AtomicU64,
}

/// Outlives the manager as long as there are threads with a slot.
struct Slots {
    chunks: Box<[OnceLock<Box<[AtomicU64]>>]>,
    /// Slots that a thread has or had. Those behind were never pinned.
    used: AtomicUsize,
    /// Of threads that have ended.
    free: Mutex<Vec<usize>>,
}

impl Slots {
    fn at(&self, idx: usize) -> &AtomicU64 {
        &self.chunks[idx / CHUNK].get().expect("made before it was used")[idx % CHUNK]
    }

    fn take(&self) -> usize {
        let mut free = self.free.lock();
        if let Some(idx) = free.pop() {
            return idx;
        }
        let idx = self.used.load(Ordering::Relaxed);
        let chunk = self.chunks.get(idx / CHUNK).expect("more threads than there can be");
        chunk.get_or_init(|| (0..CHUNK).map(|_| AtomicU64::new(UNPINNED)).collect());
        // Before the thread that asks for it can pin.
        self.used.store(idx + 1, Ordering::SeqCst);
        idx
    }
}

/// The slot of a thread.
struct Lease {
    manager: u64,
    idx: usize,
    slots: Arc<Slots>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        // It goes to another manager while it has a pin here.
        if self.slots.at(self.idx).load(Ordering::Relaxed) == UNPINNED {
            self.slots.free.lock().push(self.idx);
        }
    }
}

/// RAII handle. Drop releases the slot back to `UNPINNED`.
pub struct Guard<'a> {
    slot: &'a AtomicU64,
}

impl EpochManager {
    pub fn new() -> Self {
        Self {
            id: NEXT_MANAGER_ID.fetch_add(1, Ordering::Relaxed),
            global: AtomicU64::new(1),
            slots: Arc::new(Slots {
                chunks: (0..CHUNKS).map(|_| OnceLock::new()).collect(),
                used: AtomicUsize::new(0),
                free: Mutex::new(Vec::new()),
            }),
            held: AtomicU64::new(UNPINNED),
        }
    }

    /// Pin the current global epoch into this thread's slot until the
    /// returned guard drops. Cheap: one atomic load + one atomic store.
    pub fn pin(&self) -> Guard<'_> {
        let slot = self.slots.at(self.thread_slot());
        let epoch = self.global.load(Ordering::Acquire);
        // Release-store so a subsequent reclaimer that loads slots with
        // Acquire sees this pin published before its safety check.
        slot.store(epoch, Ordering::Release);
        Guard { slot }
    }

    /// A pin of the operation rather than of the calling thread. Pins do not
    /// nest (a thread has one slot), so a long operation whose callees pin for
    /// themselves holds its epoch with this. One holder at a time.
    pub(crate) fn hold(&self) -> Guard<'_> {
        let epoch = self.global.load(Ordering::Acquire);
        let held = self.held.swap(epoch, Ordering::AcqRel);
        assert_eq!(held, UNPINNED, "epoch hold taken twice");
        Guard { slot: &self.held }
    }

    /// Read-and-bump the global epoch. Returns the **pre-bump** value;
    /// callers tag deferred work with that value so any reader pinning
    /// after this call (whose `G_pin > pre`) can be confirmed safe.
    pub fn advance(&self) -> u64 {
        self.global.fetch_add(1, Ordering::AcqRel)
    }

    /// Current global epoch (for tagging without bumping).
    pub fn current(&self) -> u64 {
        self.global.load(Ordering::Acquire)
    }

    /// Smallest active pin epoch, or `u64::MAX` if no thread is pinned.
    /// Reclaim drains entries with `tag < min_active_pin`.
    pub fn min_active_pin(&self) -> u64 {
        let used = self.slots.used.load(Ordering::SeqCst);
        let chunks = self.slots.chunks.iter().map_while(OnceLock::get).flat_map(|chunk| chunk.iter());
        let slots = chunks.take(used).chain([&self.held]);
        let pinned = slots.map(|slot| slot.load(Ordering::Acquire)).filter(|epoch| *epoch != UNPINNED);
        pinned.min().unwrap_or(u64::MAX)
    }

    fn thread_slot(&self) -> usize {
        thread_local! {
            static LEASE: RefCell<Option<Lease>> = const { RefCell::new(None) };
        }
        LEASE.with_borrow_mut(|lease| match lease {
            Some(lease) if lease.manager == self.id => lease.idx,
            _ => {
                let idx = self.slots.take();
                *lease = Some(Lease { manager: self.id, idx, slots: self.slots.clone() });
                idx
            }
        })
    }
}

impl Default for EpochManager {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for EpochManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EpochManager")
            .field("id", &self.id)
            .field("global", &self.global.load(Ordering::Relaxed))
            .field("slots", &self.slots.used.load(Ordering::Relaxed))
            .field("min_active_pin", &self.min_active_pin())
            .finish()
    }
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.slot.store(UNPINNED, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn empty_manager_min_pin_is_max() {
        let m = EpochManager::new();
        assert_eq!(m.min_active_pin(), u64::MAX);
    }

    #[test]
    fn hold_survives_a_pin_of_the_same_thread() {
        let m = EpochManager::new();
        let held = m.hold();
        m.advance();
        drop(m.pin());
        assert_eq!(m.min_active_pin(), 1);
        drop(held);
        assert_eq!(m.min_active_pin(), u64::MAX);
    }

    #[test]
    fn pin_records_current_epoch() {
        let m = EpochManager::new();
        assert_eq!(m.current(), 1);
        let _g = m.pin();
        assert_eq!(m.min_active_pin(), 1);
    }

    #[test]
    fn drop_releases_slot() {
        let m = EpochManager::new();
        {
            let _g = m.pin();
            assert_eq!(m.min_active_pin(), 1);
        }
        assert_eq!(m.min_active_pin(), u64::MAX);
    }

    #[test]
    fn advance_returns_pre_bump_value() {
        let m = EpochManager::new();
        assert_eq!(m.advance(), 1);
        assert_eq!(m.current(), 2);
        assert_eq!(m.advance(), 2);
        assert_eq!(m.current(), 3);
    }

    #[test]
    fn pin_after_advance_observes_new_epoch() {
        let m = EpochManager::new();
        let _ = m.advance();
        let _ = m.advance();
        let _g = m.pin();
        assert_eq!(m.min_active_pin(), 3);
    }

    #[test]
    fn min_active_pin_tracks_smallest() {
        // Two threads pin at different epochs; min must be the smaller.
        let m = Arc::new(EpochManager::new());
        let g1 = m.pin();
        let m2 = m.clone();
        let t = thread::spawn(move || {
            let _ = m2.advance();
            let _ = m2.advance();
            let _g = m2.pin();
            assert_eq!(m2.min_active_pin(), 1);
        });
        t.join().unwrap();
        drop(g1);
        assert_eq!(m.min_active_pin(), u64::MAX);
    }

    #[test]
    fn each_thread_owns_its_slot() {
        // Concurrent pins from many threads must not clobber each other.
        let m = Arc::new(EpochManager::new());
        let mut handles = Vec::new();
        for _ in 0..8 {
            let m = m.clone();
            handles.push(thread::spawn(move || {
                let _g = m.pin();
                std::thread::sleep(std::time::Duration::from_millis(5));
            }));
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
        // While the worker threads are pinned, min_active_pin must be 1
        // (every pin observed global == 1, no advance happened).
        assert_eq!(m.min_active_pin(), 1);
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(m.min_active_pin(), u64::MAX);
    }

    #[test]
    fn separate_managers_use_independent_slot_pools() {
        let a = EpochManager::new();
        let b = EpochManager::new();
        let _ga = a.pin();
        let _gb = b.pin();
        assert_eq!(a.min_active_pin(), 1);
        assert_eq!(b.min_active_pin(), 1);
    }

    #[test]
    fn a_thread_that_ends_leaves_its_slot_to_the_next() {
        let m = Arc::new(EpochManager::new());
        for _ in 0..3 * CHUNK {
            let m = m.clone();
            thread::spawn(move || drop(m.pin())).join().unwrap();
        }
        assert_eq!(m.slots.used.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn there_are_slots_for_all_threads_that_are_there_at_once() {
        const THREADS: usize = CHUNK + 100;
        let m = EpochManager::new();
        let all_pinned = std::sync::Barrier::new(THREADS + 1);
        thread::scope(|s| {
            for _ in 0..THREADS {
                s.spawn(|| {
                    let _pin = m.pin();
                    all_pinned.wait();
                    all_pinned.wait();
                });
            }
            all_pinned.wait();
            m.advance();
            let _later = m.pin();
            assert_eq!(m.min_active_pin(), 1);
            assert_eq!(m.slots.used.load(Ordering::Relaxed), THREADS + 1);
            all_pinned.wait();
        });
        assert_eq!(m.min_active_pin(), u64::MAX);
    }

    #[test]
    fn a_thread_can_go_back_and_forth_between_managers() {
        let (a, b) = (EpochManager::new(), EpochManager::new());
        for _ in 0..100 {
            drop(a.pin());
            drop(b.pin());
        }
        assert_eq!(a.slots.used.load(Ordering::Relaxed), 1);
    }
}
