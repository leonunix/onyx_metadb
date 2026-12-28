//! COW radix page map: the durable `page_idx -> PageId` table of a paged
//! structure whose data pages are reached through an in-memory flat table —
//! the dedup cuckoo table and each refcount shard's array.
//!
//! # Crash model
//!
//! No page reachable from the published manifest is ever rewritten. A
//! [`PageMap::checkpoint`] writes every node covering a changed entry, plus a
//! new root, into FRESH page ids; the caller writes those pages in the
//! checkpoint's page batch, records [`PageMapCheckpoint::root`] in the
//! manifest, and frees [`PageMapCheckpoint::superseded`] only after that
//! manifest is durable. A crash anywhere recovers exactly the map the last
//! published manifest names — the data pages it lists are COW'd the same way
//! by the owning structure, so the whole structure is a consistent cut.
//!
//! # Layout
//!
//! ```text
//! root  (PageType::PageMap, key_count = ROOT_MARKER)
//!   type header: magic u32 | kind u8 | height u8 | head_extra_len u16
//!                | len u64 | child_count u32
//!   payload:     head_extra [HEAD_EXTRA_MAX] | child pid u64 × ≤ ROOT_FANOUT
//! node  (PageType::PageMap, key_count = level)
//!   type header: magic u32 | kind u8 | level u8 | reserved u16
//!                | node_index u64 | child_count u32
//!   payload:     child pid u64 × ≤ NODE_FANOUT
//! ```
//!
//! A level-0 node lists data pids; a level-`L` node lists level-`L-1` node
//! pids; the root lists level-`height-1` node pids (data pids when
//! `height == 0`). A child pid of 0 means "every entry below is 0", so sparse
//! tables (refcount arrays with holes) cost no node pages for empty ranges.
//!
//! # Concurrency
//!
//! None: a `PageMap` is plain data owned by its structure's lock. Checkpoint
//! building is pure CPU + page allocation; open is read-only IO.

use std::sync::Arc;

use crate::error::{MetaDbError, Result};
use crate::page::{PAGE_PAYLOAD_SIZE, Page, PageHeader, PageType};
use crate::page_store::PageStore;
use crate::types::{Lsn, NULL_PAGE, PageId};

const MAGIC: u32 = 0x5041_4D50; // "PMAP" little-endian
/// `key_count` marker of a root page (node pages carry their level).
pub(crate) const ROOT_MARKER: u16 = 0xFFFF;
/// Bytes reserved at the front of the root payload for owner-specific data
/// (the cuckoo's bucket count + hash seeds).
pub(crate) const HEAD_EXTRA_MAX: usize = 64;
pub(crate) const NODE_FANOUT: usize = PAGE_PAYLOAD_SIZE / 8;
pub(crate) const ROOT_FANOUT: usize = (PAGE_PAYLOAD_SIZE - HEAD_EXTRA_MAX) / 8;
/// Deepest tree `open` accepts; far above any real table
/// (`ROOT_FANOUT × NODE_FANOUT^4` ≈ 3.2e13 entries).
const MAX_HEIGHT: u8 = 4;
const READ_BATCH_PAGES: usize = 4096;

/// Owner of a page map, stamped into every page so a pid read through the
/// wrong structure is rejected instead of silently decoded.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PageMapKind {
    Cuckoo = 1,
    Refcount = 2,
}

/// Durable shape of one page map: the root pid and the pid of every node, as
/// last written. Entries themselves live in the owner's flat table.
#[derive(Clone, Debug)]
pub(crate) struct PageMap {
    kind: PageMapKind,
    root: PageId,
    height: u8,
    /// `levels[l][i]` = pid of the level-`l` node covering entries
    /// `[i * span(l), (i + 1) * span(l))`, or 0 for an all-zero range.
    levels: Vec<Vec<PageId>>,
    /// Flat-table length the durable layout covers.
    len: usize,
}

/// Result of [`PageMap::checkpoint`].
pub(crate) struct PageMapCheckpoint {
    next: PageMap,
    /// Fresh pages to write (and sync) before the manifest naming
    /// [`Self::root`] is published.
    pub(crate) sealed: Vec<(PageId, Arc<Page>)>,
    /// Node / root pids of the layout being replaced. Still reachable from
    /// the published manifest: free only after the new root is durable.
    pub(crate) superseded: Vec<PageId>,
}

impl PageMapCheckpoint {
    /// Root pid to record in the manifest.
    pub(crate) fn root(&self) -> PageId {
        self.next.root
    }

    /// Whether this checkpoint writes anything. An unchanged map returns the
    /// current root with nothing to write or free.
    pub(crate) fn is_noop(&self) -> bool {
        self.sealed.is_empty()
    }

    /// Fresh pids this checkpoint allocated (to free if it is abandoned
    /// before publication).
    pub(crate) fn fresh_pids(&self) -> Vec<PageId> {
        self.sealed.iter().map(|(pid, _)| *pid).collect()
    }

    /// Layout to install once the manifest naming [`Self::root`] is durable.
    pub(crate) fn into_next(self) -> PageMap {
        self.next
    }
}

/// Entries covered by one level-`level` node.
fn span(level: usize) -> usize {
    NODE_FANOUT.saturating_pow(level as u32 + 1)
}

/// Smallest height whose capacity covers `len` entries.
fn height_for(len: usize) -> u8 {
    let mut height = 0u8;
    let mut capacity = ROOT_FANOUT;
    while capacity < len {
        height += 1;
        capacity = capacity.saturating_mul(NODE_FANOUT);
    }
    height
}

fn node_count(len: usize, level: usize) -> usize {
    len.div_ceil(span(level))
}

fn read_u64(bytes: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(bytes[off..off + 8].try_into().unwrap())
}

fn read_u32(bytes: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(bytes[off..off + 4].try_into().unwrap())
}

fn write_children(page: &mut Page, children: &[PageId], offset: usize) {
    let payload = page.payload_mut();
    for (i, &child) in children.iter().enumerate() {
        let off = offset + i * 8;
        payload[off..off + 8].copy_from_slice(&child.to_le_bytes());
    }
}

fn read_children(page: &Page, count: usize, offset: usize, out: &mut [PageId]) {
    let payload = page.payload();
    for (i, slot) in out.iter_mut().enumerate().take(count) {
        *slot = read_u64(payload, offset + i * 8);
    }
}

impl PageMap {
    /// A map with no durable layout yet. Its first checkpoint writes every
    /// node; used for fresh structures and for tables migrated from the
    /// legacy linked meta chain.
    pub(crate) fn empty(kind: PageMapKind) -> Self {
        Self {
            kind,
            root: NULL_PAGE,
            height: 0,
            levels: Vec::new(),
            len: 0,
        }
    }

    pub(crate) fn root(&self) -> PageId {
        self.root
    }

    /// Every page this layout occupies: the root plus each non-zero node.
    pub(crate) fn referenced_pids(&self) -> Vec<PageId> {
        let mut out = Vec::new();
        if self.root != NULL_PAGE {
            out.push(self.root);
        }
        for level in &self.levels {
            out.extend(level.iter().copied().filter(|&pid| pid != 0));
        }
        out
    }

    /// Whether the page at `pid` is a page-map root (vs. a legacy linked
    /// meta-chain head of the same structure).
    pub(crate) fn is_root_page(page: &Page) -> Result<bool> {
        let header = page.header()?;
        Ok(header.page_type == PageType::PageMap && header.key_count == ROOT_MARKER)
    }

    /// Load the map rooted at `root`. Returns the layout, the flat table, and
    /// the root's owner-specific `head_extra` bytes.
    pub(crate) fn open(
        page_store: &PageStore,
        root: PageId,
        kind: PageMapKind,
    ) -> Result<(Self, Vec<PageId>, Vec<u8>)> {
        let root_page = page_store.read_page(root)?;
        let header = root_page.header()?;
        let th = root_page.type_header();
        if header.page_type != PageType::PageMap
            || header.key_count != ROOT_MARKER
            || read_u32(th, 0) != MAGIC
            || th[4] != kind as u8
        {
            return Err(MetaDbError::Corruption(format!(
                "page {root} is not a {kind:?} page-map root (type {:?}, key_count {:#x})",
                header.page_type, header.key_count
            )));
        }
        let height = th[5];
        let head_extra_len = u16::from_le_bytes([th[6], th[7]]) as usize;
        let len = read_u64(th, 8) as usize;
        let root_children = read_u32(th, 16) as usize;
        if height > MAX_HEIGHT
            || head_extra_len > HEAD_EXTRA_MAX
            || height != height_for(len)
            || root_children > ROOT_FANOUT
        {
            return Err(MetaDbError::Corruption(format!(
                "page-map root {root}: bad shape (height {height}, len {len}, \
                 head_extra {head_extra_len}, children {root_children})"
            )));
        }
        let head_extra = root_page.payload()[..head_extra_len].to_vec();

        let height_usize = height as usize;
        let mut levels: Vec<Vec<PageId>> = (0..height_usize)
            .map(|level| vec![0; node_count(len, level)])
            .collect();
        let mut table = vec![0; len];
        // The root's children are the top level (or the table at height 0).
        let top_count = if height_usize == 0 {
            len
        } else {
            node_count(len, height_usize - 1)
        };
        if root_children != top_count {
            return Err(MetaDbError::Corruption(format!(
                "page-map root {root}: {root_children} children, expected {top_count}"
            )));
        }
        if height_usize == 0 {
            read_children(&root_page, len, HEAD_EXTRA_MAX, &mut table);
        } else {
            read_children(
                &root_page,
                top_count,
                HEAD_EXTRA_MAX,
                &mut levels[height_usize - 1],
            );
        }
        for level in (0..height_usize).rev() {
            let pids: Vec<(usize, PageId)> = levels[level]
                .iter()
                .copied()
                .enumerate()
                .filter(|&(_, pid)| pid != 0)
                .collect();
            let below_len = if level == 0 {
                len
            } else {
                node_count(len, level - 1)
            };
            for chunk in pids.chunks(READ_BATCH_PAGES) {
                let ids: Vec<PageId> = chunk.iter().map(|&(_, pid)| pid).collect();
                let pages = page_store.read_pages(&ids)?;
                for (&(node_index, pid), page) in chunk.iter().zip(pages.iter()) {
                    let header = page.header()?;
                    let th = page.type_header();
                    let start = node_index * NODE_FANOUT;
                    let expected = (below_len - start).min(NODE_FANOUT);
                    if header.page_type != PageType::PageMap
                        || header.key_count != level as u16
                        || read_u32(th, 0) != MAGIC
                        || th[4] != kind as u8
                        || th[5] != level as u8
                        || read_u64(th, 8) != node_index as u64
                        || read_u32(th, 16) as usize != expected
                    {
                        return Err(MetaDbError::Corruption(format!(
                            "page-map node {pid} (level {level}, index {node_index}) has a \
                             mismatched header"
                        )));
                    }
                    let dest = if level == 0 {
                        &mut table[start..start + expected]
                    } else {
                        &mut levels[level - 1][start..start + expected]
                    };
                    read_children(page, expected, 0, dest);
                }
            }
        }
        Ok((
            Self {
                kind,
                root,
                height,
                levels,
                len,
            },
            table,
            head_extra,
        ))
    }

    /// Build the next layout for `table`. `dirty` lists the entries whose
    /// value changed since this layout was written (any order, duplicates
    /// allowed); growth past the durable length is detected here. Every
    /// node covering a dirty entry is rebuilt into a fresh pid, and the root
    /// is always rewritten when anything changed. A shape change (first
    /// write, height change, shrink) rebuilds every node.
    pub(crate) fn checkpoint(
        &self,
        page_store: &PageStore,
        head_extra: &[u8],
        table: &[PageId],
        dirty: &[usize],
        generation: Lsn,
    ) -> Result<PageMapCheckpoint> {
        if head_extra.len() > HEAD_EXTRA_MAX {
            return Err(MetaDbError::InvalidArgument(format!(
                "page-map head_extra of {} bytes exceeds {HEAD_EXTRA_MAX}",
                head_extra.len()
            )));
        }
        let len = table.len();
        let full = self.root == NULL_PAGE || height_for(len) != self.height || len < self.len;

        let dirty_entries: Vec<usize> = if full {
            Vec::new()
        } else {
            let mut d: Vec<usize> = dirty.iter().copied().filter(|&i| i < len).collect();
            d.extend(self.len..len);
            d.sort_unstable();
            d.dedup();
            d
        };
        if !full && dirty_entries.is_empty() {
            return Ok(PageMapCheckpoint {
                next: self.clone(),
                sealed: Vec::new(),
                superseded: Vec::new(),
            });
        }

        let mut superseded: Vec<PageId> = Vec::new();
        if full {
            superseded.extend(self.referenced_pids());
        } else if self.root != NULL_PAGE {
            superseded.push(self.root);
        }

        let mut sealed: Vec<(PageId, Arc<Page>)> = Vec::new();
        match self.build_levels(
            page_store,
            head_extra,
            table,
            full,
            dirty_entries,
            generation,
            &mut superseded,
            &mut sealed,
        ) {
            Ok(next) => Ok(PageMapCheckpoint {
                next,
                sealed,
                superseded,
            }),
            Err(err) => {
                // Nothing was written; hand every fresh pid straight back.
                let fresh: Vec<PageId> = sealed.iter().map(|(pid, _)| *pid).collect();
                if !fresh.is_empty()
                    && let Err(free_err) = page_store.free_many(&fresh, 0)
                {
                    tracing::warn!(
                        pages = fresh.len(),
                        error = %free_err,
                        "page-map checkpoint: failed to free fresh pids after an error"
                    );
                }
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_levels(
        &self,
        page_store: &PageStore,
        head_extra: &[u8],
        table: &[PageId],
        full: bool,
        mut dirty_entries: Vec<usize>,
        generation: Lsn,
        superseded: &mut Vec<PageId>,
        sealed: &mut Vec<(PageId, Arc<Page>)>,
    ) -> Result<PageMap> {
        let len = table.len();
        let height = height_for(len);
        let height_usize = height as usize;
        let mut levels: Vec<Vec<PageId>> = (0..height_usize)
            .map(|level| {
                let count = node_count(len, level);
                if full {
                    vec![0; count]
                } else {
                    let mut v = self.levels.get(level).cloned().unwrap_or_default();
                    v.resize(count, 0);
                    v
                }
            })
            .collect();
        // Bottom-up: a level-L node lists level-(L-1) pids, known only once
        // that level is allocated, so each level is one allocation batch.
        for level in 0..height_usize {
            let below_len = if level == 0 {
                len
            } else {
                node_count(len, level - 1)
            };
            let indices: Vec<usize> = if full {
                (0..node_count(len, level)).collect()
            } else {
                let mut v: Vec<usize> = dirty_entries.iter().map(|&i| i / NODE_FANOUT).collect();
                v.dedup();
                v
            };
            let mut nodes: Vec<(usize, Vec<PageId>)> = Vec::new();
            for &index in &indices {
                let start = index * NODE_FANOUT;
                let end = (start + NODE_FANOUT).min(below_len);
                let children: Vec<PageId> = if level == 0 {
                    table[start..end].to_vec()
                } else {
                    levels[level - 1][start..end].to_vec()
                };
                let old = levels[level][index];
                if old != 0 && !full {
                    superseded.push(old);
                }
                levels[level][index] = 0;
                if children.iter().any(|&pid| pid != 0) {
                    nodes.push((index, children));
                }
            }
            if !nodes.is_empty() {
                let fresh = page_store.allocate_batch(nodes.len())?;
                for ((index, children), pid) in nodes.into_iter().zip(fresh) {
                    levels[level][index] = pid;
                    sealed.push((
                        pid,
                        Arc::new(self.node_page(page_store, pid, level, index, &children, generation)),
                    ));
                }
            }
            dirty_entries = indices;
        }

        let root_children: Vec<PageId> = if height_usize == 0 {
            table.to_vec()
        } else {
            levels[height_usize - 1].clone()
        };
        let root = page_store.allocate()?;
        let mut page = Page::new(PageHeader {
            page_type: PageType::PageMap,
            version: crate::page::PAGE_VERSION,
            key_count: ROOT_MARKER,
            flags: 0,
            generation,
            birth_lsn: generation,
        });
        {
            let th = page.type_header_mut();
            th[0..4].copy_from_slice(&MAGIC.to_le_bytes());
            th[4] = self.kind as u8;
            th[5] = height;
            th[6..8].copy_from_slice(&(head_extra.len() as u16).to_le_bytes());
            th[8..16].copy_from_slice(&(len as u64).to_le_bytes());
            th[16..20].copy_from_slice(&(root_children.len() as u32).to_le_bytes());
        }
        page.payload_mut()[..head_extra.len()].copy_from_slice(head_extra);
        write_children(&mut page, &root_children, HEAD_EXTRA_MAX);
        page.seal_at(root, page_store.seal_epoch());
        sealed.push((root, Arc::new(page)));
        Ok(PageMap {
            kind: self.kind,
            root,
            height,
            levels,
            len,
        })
    }

    fn node_page(
        &self,
        page_store: &PageStore,
        pid: PageId,
        level: usize,
        index: usize,
        children: &[PageId],
        generation: Lsn,
    ) -> Page {
        let mut page = Page::new(PageHeader {
            page_type: PageType::PageMap,
            version: crate::page::PAGE_VERSION,
            key_count: level as u16,
            flags: 0,
            generation,
            birth_lsn: generation,
        });
        {
            let th = page.type_header_mut();
            th[0..4].copy_from_slice(&MAGIC.to_le_bytes());
            th[4] = self.kind as u8;
            th[5] = level as u8;
            th[8..16].copy_from_slice(&(index as u64).to_le_bytes());
            th[16..20].copy_from_slice(&(children.len() as u32).to_le_bytes());
        }
        write_children(&mut page, children, 0);
        page.seal_at(pid, page_store.seal_epoch());
        page
    }
}

/// Read-only load of a structure head in either format: a page-map root of
/// `kind`, or a legacy linked meta chain (`legacy_type` / marker /
/// `legacy_head_extra` as the owner wrote it). Returns the flat table and
/// every page the map / chain itself occupies (for verifiers and
/// reachability walks).
pub(crate) fn load_table_any_format(
    page_store: &PageStore,
    head: PageId,
    kind: PageMapKind,
    legacy_type: PageType,
    legacy_key_count: u16,
    legacy_head_extra: usize,
) -> Result<(Vec<PageId>, Vec<PageId>)> {
    let page = page_store.read_page(head)?;
    if PageMap::is_root_page(&page)? {
        let (map, table, _) = PageMap::open(page_store, head, kind)?;
        return Ok((table, map.referenced_pids()));
    }
    let read = crate::paged_meta::read_chain(
        page_store,
        head,
        legacy_type,
        legacy_key_count,
        legacy_head_extra,
    )?;
    Ok((read.page_table, read.chain_pids))
}

#[cfg(test)]
mod tests;
