//! Which L2P pages would nothing name any more if one tree went away.
//!
//! A page never moves inside a tree: insert links a fresh page, COW puts the
//! copy into the slot of the original, `grow_root` puts the old root into slot
//! 0 of the new one, and a clone starts from its source's per-shard roots. So
//! two trees share a page exactly when they hold it at the same shard, level
//! and base LBA, and a shared page shares everything below it. Comparing the
//! trees position by position therefore visits only index pages on paths where
//! they differ: no leaf is ever read, and unrelated trees not at all.

use std::collections::HashMap;

use parking_lot::Mutex;

use super::*;
use crate::page::Page;
use crate::page_set::PageSet;
use crate::paged::format::{INDEX_FANOUT, index_child_at, page_level};
use crate::types::NULL_PAGE;

const WALK_THREADS: usize = 16;
const NODES_PER_BATCH: usize = 64;

/// A tree that stays: its per-shard roots now, and at the time of the earlier
/// walk this one continues (`was == now` for one that cannot have changed).
pub(super) struct Survivor<'a> {
    pub(super) was: &'a [PageId],
    pub(super) now: &'a [PageId],
}

/// What a tree holds at one position.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cell {
    Nothing,
    Page(PageId),
    /// The tree is lower than this position; its root (of the given level)
    /// sits below it at slot 0 of every level.
    Above(PageId, u8),
}

/// A page of the dropped tree no survivor holds, and what they hold instead.
struct Node {
    pid: PageId,
    level: u8,
    /// Distinct `(was, now)` pairs.
    others: Vec<(Cell, Cell)>,
}

pub(super) enum Walk {
    /// Everything exclusive to the dropped tree.
    Full,
    /// Only where some survivor changed since its `was` roots: what became
    /// exclusive since then, plus pages the earlier walk found already.
    Changes,
}

/// Pages reachable from `dropped` (one root per shard) and from no survivor.
/// The caller keeps every root's pages from being reused (an epoch pin, or the
/// gate that excludes writers) and has made them durable.
pub(super) fn exclusive_l2p_pages(
    cache: &PageCache,
    dropped: &[PageId],
    survivors: &[Survivor<'_>],
    walk: Walk,
) -> Result<PageSet> {
    let only_changes = matches!(walk, Walk::Changes);
    let mut frontier = Vec::new();
    for (shard, &root) in dropped.iter().enumerate() {
        if root == NULL_PAGE {
            continue;
        }
        let level = page_level(&*cache.get(root)?)?;
        let mut others = Vec::new();
        for survivor in survivors {
            let at = |roots: &[PageId]| {
                let root = roots.get(shard).copied().ok_or_else(|| {
                    MetaDbError::Corruption("L2P trees with different shard counts".into())
                })?;
                cell_at_level(cache, root, level)
            };
            others.push((at(survivor.was)?, at(survivor.now)?));
        }
        frontier.extend(node_unless_settled(root, level, others, only_changes));
    }

    let found = Mutex::new((PageSet::default(), Vec::new()));
    while !frontier.is_empty() {
        let batches: Vec<&[Node]> = frontier.chunks(NODES_PER_BATCH).collect();
        crate::par::for_each_index(WALK_THREADS, batches.len(), |i| {
            let (pages, nodes) = expand(cache, batches[i], only_changes)?;
            let mut found = found.lock();
            found.0.extend(pages);
            found.1.extend(nodes);
            Ok(())
        })?;
        frontier = std::mem::take(&mut found.lock().1);
    }
    Ok(found.into_inner().0)
}

fn cell_at_level(cache: &PageCache, root: PageId, level: u8) -> Result<Cell> {
    let mut pid = root;
    while pid != NULL_PAGE {
        let page = cache.get(pid)?;
        let at = page_level(&page)?;
        if at < level {
            return Ok(Cell::Above(pid, at));
        }
        if at == level {
            return Ok(Cell::Page(pid));
        }
        pid = index_child_at(&page, 0);
    }
    Ok(Cell::Nothing)
}

/// The node for `pid`, unless a survivor holds it (then everything below is
/// shared too) or nothing changed here since the walk being continued.
fn node_unless_settled(
    pid: PageId,
    level: u8,
    mut others: Vec<(Cell, Cell)>,
    only_changes: bool,
) -> Option<Node> {
    if others.iter().any(|&(_, now)| now == Cell::Page(pid)) {
        return None;
    }
    if only_changes && others.iter().all(|(was, now)| was == now) {
        return None;
    }
    let mut distinct = 0;
    for i in 0..others.len() {
        let pair = others[i];
        if pair != (Cell::Nothing, Cell::Nothing) && !others[..distinct].contains(&pair) {
            others[distinct] = pair;
            distinct += 1;
        }
    }
    others.truncate(distinct);
    Some(Node { pid, level, others })
}

/// The exclusive pages of one batch (its nodes, and their children when those
/// are leaves) and the exclusive index pages one level below.
fn expand(
    cache: &PageCache,
    nodes: &[Node],
    only_changes: bool,
) -> Result<(Vec<PageId>, Vec<Node>)> {
    let mut wanted = Vec::new();
    for node in nodes.iter().filter(|node| node.level > 0) {
        wanted.push(node.pid);
        for cell in node.others.iter().flat_map(|&(was, now)| [was, now]) {
            if let Cell::Page(pid) = cell {
                wanted.push(pid);
            }
        }
    }
    wanted.sort_unstable();
    wanted.dedup();
    // A full walk may be far larger than the cache; the short one runs with
    // commits stopped and mostly touches pages the live trees keep cached.
    let pages: Vec<Arc<Page>> = if only_changes {
        cache.get_many(&wanted)?
    } else {
        cache.get_many_bypass(&wanted)?.into_iter().map(Arc::new).collect()
    };
    let pages: HashMap<PageId, Arc<Page>> = wanted.into_iter().zip(pages).collect();
    let index_page = |pid: PageId, level: u8| -> Result<&Page> {
        let page = pages[&pid].as_ref();
        let actual = page_level(page)?;
        if actual != level {
            return Err(MetaDbError::Corruption(format!(
                "exclusive_l2p_pages: page {pid} has level {actual}, expected {level}"
            )));
        }
        Ok(page)
    };

    let mut exclusive = Vec::new();
    let mut below = Vec::new();
    for node in nodes {
        exclusive.push(node.pid);
        let Some(child_level) = node.level.checked_sub(1) else {
            continue;
        };
        for cell in node.others.iter().flat_map(|&(was, now)| [was, now]) {
            if let Cell::Page(pid) = cell {
                index_page(pid, node.level)?;
            }
        }
        let child_of = |cell: Cell, slot: usize| match cell {
            Cell::Page(pid) => match index_child_at(&pages[&pid], slot) {
                NULL_PAGE => Cell::Nothing,
                child => Cell::Page(child),
            },
            Cell::Above(root, level) if slot == 0 && level == child_level => Cell::Page(root),
            Cell::Above(root, level) if slot == 0 => Cell::Above(root, level),
            Cell::Above(..) | Cell::Nothing => Cell::Nothing,
        };
        let page = index_page(node.pid, node.level)?;
        for slot in 0..INDEX_FANOUT {
            let child = index_child_at(page, slot);
            if child == NULL_PAGE {
                continue;
            }
            let others = node.others.iter();
            let others = others.map(|&(was, now)| (child_of(was, slot), child_of(now, slot)));
            match node_unless_settled(child, child_level, others.collect(), only_changes) {
                Some(_) if child_level == 0 => exclusive.push(child),
                Some(child) => below.push(child),
                None => {}
            }
        }
    }
    Ok((exclusive, below))
}
