use super::*;

/// Counters returned by [`PagedL2p::warmup_index_pages`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct WarmupStats {
    /// Index pages successfully pinned. Leaf pages are never pinned.
    pub pages_pinned: u64,
    /// True if the walk was cut short by the cache's pin budget.
    pub skipped_budget: bool,
}

/// One entry in the delta between two subtrees. Emitted by
/// [`PagedL2p::diff_subtrees`] and surfaced via `Db::diff`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DiffEntry {
    /// Key exists in B but not in A.
    AddedInB { key: u64, new: L2pValue },
    /// Key exists in A but not in B.
    RemovedInB { key: u64, old: L2pValue },
    /// Key exists in both; value changed.
    Changed {
        key: u64,
        old: L2pValue,
        new: L2pValue,
    },
}

impl DiffEntry {
    /// Key this diff entry concerns.
    pub fn key(&self) -> u64 {
        match self {
            Self::AddedInB { key, .. }
            | Self::RemovedInB { key, .. }
            | Self::Changed { key, .. } => *key,
        }
    }
}

/// Iterator returned by [`PagedL2p::range`]. All items are materialised
/// up-front — range scans on Onyx's L2P are rare (snapshot exports,
/// debug tools) so eager collection keeps the implementation simple.
pub struct PagedRangeIter {
    inner: std::vec::IntoIter<(u64, L2pValue)>,
}

impl PagedRangeIter {
    pub(crate) fn new(mut items: Vec<(u64, L2pValue)>) -> Self {
        items.sort_unstable_by_key(|(k, _)| *k);
        Self {
            inner: items.into_iter(),
        }
    }
}

impl Iterator for PagedRangeIter {
    type Item = Result<(u64, L2pValue)>;
    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(Ok)
    }
}
