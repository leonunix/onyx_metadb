//! Which shards fold their delta segments back into their base pages in a
//! checkpoint ("condense").
//!
//! A shard is full after `K` segments, or when it holds its share of the
//! entries that may be in memory. All shards append in every cycle, so they
//! would get full in the same one, and that cycle wrote ten times the pages of
//! the others: on the box 230k within 2 s, which the user writes to the same
//! disks had to wait for. So they take turns: each cycle admits as many
//! condenses as the shards need on average to not get fuller, the fullest ones
//! first.

/// What one shard has accumulated since its last condense.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ShardLoad {
    pub shard: usize,
    pub segments: u64,
    pub entries: u64,
    /// Does not wait for its turn.
    pub forced: bool,
}

/// Of what makes a shard full, how much it must have for a turn, and at how much
/// it does not wait for one any more. The latter only after its load jumped.
const MIN_FILL: f64 = 0.5;
const MAX_FILL: f64 = 2.0;

pub(crate) struct CondenseTurns {
    /// Segments that make a shard full. 0: any number is fine.
    max_segments: u64,
    /// Entries that make a shard full.
    max_entries: u64,
    /// Condenses that are due by now, in fractions of one.
    credit: f64,
}

impl CondenseTurns {
    pub fn new(max_segments: u64, max_entries: u64) -> Self {
        Self {
            max_segments,
            max_entries: max_entries.max(1),
            credit: 0.0,
        }
    }

    fn fill(&self, load: &ShardLoad) -> f64 {
        let by_entries = load.entries as f64 / self.max_entries as f64;
        match self.max_segments {
            0 => by_entries,
            max => by_entries.max(load.segments as f64 / max as f64),
        }
    }

    /// The shards that condense in this cycle, of those that are flushed in it.
    /// `fits` says whether there is room for the pages of one; if not it waits,
    /// and another may go.
    pub fn next(&mut self, loads: &[ShardLoad], mut fits: impl FnMut(usize) -> bool) -> Vec<usize> {
        let growth: f64 = loads
            .iter()
            .filter(|load| load.segments > 0)
            .map(|load| self.fill(load) / load.segments as f64)
            .sum();
        // What nobody was full enough for is not made up for in one cycle.
        self.credit = (self.credit + growth).min(growth.ceil());
        let mut due: Vec<(bool, f64, usize)> = loads
            .iter()
            .map(|load| (load, self.fill(load)))
            .filter(|(load, fill)| load.forced || (load.segments > 0 && *fill >= MIN_FILL))
            .map(|(load, fill)| (load.forced || fill > MAX_FILL, fill, load.shard))
            .collect();
        due.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.total_cmp(&a.1)).then(a.2.cmp(&b.2)));
        let mut admitted = Vec::new();
        for (now, _, shard) in due {
            // Sums of fractions like 1/3 are a little short of 1.
            if !now && self.credit < 1.0 - 1e-6 {
                break;
            }
            if fits(shard) {
                self.credit = (self.credit - 1.0).max(0.0);
                admitted.push(shard);
            }
        }
        admitted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Shards that each append one segment of `entries(cycle)` entries per cycle
    /// or condense, for `cycles`. Returns who condensed in each, and the most
    /// entries that a shard ever had.
    fn run(
        shards: usize,
        turns: &mut CondenseTurns,
        cycles: usize,
        entries: impl Fn(usize) -> u64,
    ) -> (Vec<Vec<usize>>, u64) {
        let mut state = vec![(0u64, 0u64); shards];
        let mut most = 0;
        let mut out = Vec::new();
        for cycle in 0..cycles {
            let load = |(shard, (segments, entries)): (usize, &(u64, u64))| ShardLoad {
                shard,
                segments: *segments,
                entries: *entries,
                forced: false,
            };
            let loads: Vec<_> = state.iter().enumerate().map(load).collect();
            let admitted = turns.next(&loads, |_| true);
            for (shard, (segments, held)) in state.iter_mut().enumerate() {
                if admitted.contains(&shard) {
                    (*segments, *held) = (0, 0);
                } else {
                    *segments += 1;
                    *held += entries(cycle);
                    most = most.max(*held);
                }
            }
            out.push(admitted);
        }
        (out, most)
    }

    #[test]
    fn a_single_shard_condenses_when_it_is_full() {
        for k in 1..12u64 {
            let (cycles, _) = run(1, &mut CondenseTurns::new(k, 1000), 100, |_| 0);
            let at: Vec<usize> = (0..100).filter(|i| !cycles[*i].is_empty()).collect();
            assert_eq!(at[0], k as usize, "after {k} appends");
            assert!(at.windows(2).all(|w| w[1] - w[0] == k as usize + 1), "{k}: {at:?}");
        }
    }

    /// Whichever of the two makes them full, and in cycles that have nothing in
    /// common with the number of shards.
    #[test]
    fn full_shards_take_turns() {
        for (k, entries) in [(8, 0), (8, 40), (1000, 40), (0, 40), (5, 1), (8, 230), (8, 90)] {
            let mut turns = CondenseTurns::new(k, 100);
            let (cycles, most) = run(16, &mut turns, 200, |_| entries);
            // How many cycles until a shard is full.
            let full = (100.0 / entries as f64).min(if k == 0 { f64::MAX } else { k as f64 });
            let per_cycle = 16.0 / full;
            let most_at_once = cycles.iter().map(|c| c.len()).max().unwrap();
            assert!(
                most_at_once as f64 <= per_cycle.ceil() || full < 1.0,
                "k {k} entries {entries}: {most_at_once} at once, {per_cycle} needed"
            );
            assert!(most <= 200 + entries, "k {k} entries {entries}: {most} in memory");
            // Not more often than without turns, once they are apart.
            let late: usize = cycles[100..].iter().map(|c| c.len()).sum();
            assert!(
                late as f64 <= 100.0 * per_cycle + 16.0,
                "k {k} entries {entries}: {late} condenses"
            );
            for shard in 0..16 {
                let gap = cycles[100..].iter().position(|c| c.contains(&shard));
                assert!(gap.unwrap() as f64 <= 2.0 * full + 2.0, "shard {shard} starves");
            }
        }
    }

    /// A load that jumps is held at the limit.
    #[test]
    fn a_jump_is_bounded() {
        let mut turns = CondenseTurns::new(8, 100);
        let jump = |cycle| if cycle % 50 < 25 { 1 } else { 60 };
        let (_, most) = run(16, &mut turns, 300, jump);
        assert!(most <= 260, "{most} in memory");
    }

    #[test]
    fn one_that_does_not_fit_leaves_its_turn_to_another() {
        let loads: Vec<_> = (0..4)
            .map(|shard| ShardLoad {
                shard,
                segments: 8,
                entries: 0,
                forced: shard == 3,
            })
            .collect();
        let mut turns = CondenseTurns::new(8, 100);
        // Growth is 4/8. The forced one goes, and nobody else yet.
        assert_eq!(turns.next(&loads, |_| true), [3]);
        assert_eq!(turns.next(&loads[..3], |_| true), []);
        assert_eq!(turns.next(&loads[..3], |shard| shard != 0), []);
        assert_eq!(turns.next(&loads[..3], |shard| shard != 0), [1]);
    }
}
