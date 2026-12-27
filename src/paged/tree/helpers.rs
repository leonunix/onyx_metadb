use super::*;

/// Merge two ascending `(key, value)` streams into `DiffEntry` items in
/// ascending key order. Same shape as `btree::merge_diff_into` so tests
/// that assert diff ordering don't need special casing.
pub(super) fn merge_diff_into(
    a: &[(u64, L2pValue)],
    b: &[(u64, L2pValue)],
    out: &mut Vec<DiffEntry>,
) {
    let mut i = 0usize;
    let mut j = 0usize;
    while i < a.len() && j < b.len() {
        match a[i].0.cmp(&b[j].0) {
            std::cmp::Ordering::Less => {
                out.push(DiffEntry::RemovedInB {
                    key: a[i].0,
                    old: a[i].1,
                });
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                out.push(DiffEntry::AddedInB {
                    key: b[j].0,
                    new: b[j].1,
                });
                j += 1;
            }
            std::cmp::Ordering::Equal => {
                if !a[i].1.is_same_mapping(&b[j].1) {
                    out.push(DiffEntry::Changed {
                        key: a[i].0,
                        old: a[i].1,
                        new: b[j].1,
                    });
                }
                i += 1;
                j += 1;
            }
        }
    }
    while i < a.len() {
        out.push(DiffEntry::RemovedInB {
            key: a[i].0,
            old: a[i].1,
        });
        i += 1;
    }
    while j < b.len() {
        out.push(DiffEntry::AddedInB {
            key: b[j].0,
            new: b[j].1,
        });
        j += 1;
    }
}
