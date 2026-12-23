//! Fan one pass over independent work items out over a few scoped threads.
//!
//! For full walks at open (dedup filter rebuild, onyx's allocator rebuild)
//! whose length is the length of a restart. Not for steady-state work: the
//! threads live only for the call.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::error::Result;

/// Run `work(i)` for every `i in 0..count` on up to `threads` threads, the
/// caller's included. Items are claimed one at a time in ascending order. The
/// first error stops further claims and is returned.
pub(crate) fn for_each_index(
    threads: usize,
    count: usize,
    work: impl Fn(usize) -> Result<()> + Sync,
) -> Result<()> {
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let run = || -> Result<()> {
        while !failed.load(Ordering::Relaxed) {
            let item = next.fetch_add(1, Ordering::Relaxed);
            if item >= count {
                break;
            }
            work(item).inspect_err(|_| failed.store(true, Ordering::Relaxed))?;
        }
        Ok(())
    };
    let helpers = threads.min(count).saturating_sub(1);
    std::thread::scope(|scope| {
        let spawned: Vec<_> = (0..helpers).map(|_| scope.spawn(&run)).collect();
        let mine = run();
        spawned
            .into_iter()
            .map(|handle| handle.join().unwrap_or_else(|p| std::panic::resume_unwind(p)))
            .fold(mine, |acc, result| acc.and(result))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::MetaDbError;

    #[test]
    fn every_index_runs_once_at_any_thread_count() {
        for threads in [0, 1, 3, 64] {
            for count in [0, 1, 2, 1000] {
                let seen: Vec<AtomicUsize> = (0..count).map(|_| AtomicUsize::new(0)).collect();
                for_each_index(threads, count, |i| {
                    seen[i].fetch_add(1, Ordering::Relaxed);
                    Ok(())
                })
                .unwrap();
                assert!(seen.iter().all(|n| n.load(Ordering::Relaxed) == 1));
            }
        }
    }

    #[test]
    fn an_error_is_returned_and_stops_new_claims() {
        for threads in [1, 4] {
            let ran = AtomicUsize::new(0);
            let err = for_each_index(threads, 1_000_000, |i| {
                ran.fetch_add(1, Ordering::Relaxed);
                match i {
                    10 => Err(MetaDbError::Corruption("ten".into())),
                    _ => Ok(()),
                }
            });
            assert!(err.unwrap_err().to_string().contains("ten"));
            assert!(ran.load(Ordering::Relaxed) < 1_000_000);
        }
    }
}
