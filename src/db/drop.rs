//! Dropping snapshots and volumes.
//!
//! A drop is one manifest edit that an ordinary sync cycle publishes: the entry
//! disappears, a snapshot's heir takes over the merged page dead list, and the
//! pages nothing names any more are parked, so that same manifest records them
//! free. There is no journal record, hence no limit on what one drop can free.
//!
//! 1. Plan, holding `lifecycle_op_lock` only: compare the index pages of the
//!    dying tree with the trees that can share pages with it ([`exclusive`])
//!    and write the heir's new dead list. An epoch hold keeps every page the
//!    plan has seen from being reused, so each further round looks only at what
//!    changed since the last one.
//! 2. Publish, under `drop_gate.write`: a sync cycle, one more round for the
//!    short time since the last one, and the sync cycle that publishes.
//! 3. Return the pages in batches, holding nothing.
//!
//! A crash before the publish leaves everything as it was, a crash after it
//! leaves the drop complete. In both cases the persisted free bitmap already
//! lists the pages nothing names (the unused new dead list, or the dropped
//! pages), and replay has nothing to do.
//!
//! [`exclusive`]: super::exclusive

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::exclusive::{Survivor, Walk, exclusive_l2p_pages};
use super::lifecycle::DeadListKind;
use super::*;
use crate::deadlist::{DeadRecord, SegmentInfo};
use crate::manifest::{VOLUME_FLAG_CLONE_LINEAGE, VOLUME_FLAG_CLONE_SOURCE};
use crate::metrics::FlushKind;
use crate::page::PageType;
use crate::page_set::PageSet;
use crate::types::NULL_PAGE;

/// Planning repeats until a round is this short; the last one runs with
/// commits stopped.
const ROUND_GOAL: Duration = Duration::from_millis(100);
const MAX_ROUNDS: usize = 6;
/// Records per segment of a merged dead list.
const MERGED_SEGMENT_RECORDS: usize = 1 << 16;
const FREE_BATCH_PAGES: usize = 1 << 16;
/// A volume's chains can be re-anchored by the lineage GC and the livelist
/// condenser until the cycle's window; how often to look again.
const PUBLISH_ATTEMPTS: usize = 8;

/// `(head, tail)` of a segment chain.
type Anchors = (PageId, PageId);

/// The drop the next sync cycle publishes.
pub(super) struct PendingDrop {
    change: Change,
    /// Named by no manifest once the change is published.
    frees: PageSet,
    /// Parked pages the change makes a manifest name.
    keeps: PageSet,
    state: PublishState,
}

enum Change {
    Snapshot {
        id: SnapshotId,
        volume: Arc<Volume>,
        /// `None`: the volume's head.
        heir: Option<SnapshotId>,
        /// The heir's dead list the plan was made from, and its replacement.
        heir_chain: Anchors,
        merged: Anchors,
    },
    Volume {
        volume: Arc<Volume>,
        chains: [Anchors; 4],
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum PublishState {
    Queued,
    Admitted,
    Refused,
    Published,
}

/// An L2P tree the manifest names.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Tree {
    Head(VolumeOrdinal),
    Snapshot(SnapshotId),
}

impl Tree {
    fn roots(self, manifest: &Manifest) -> Result<Vec<PageId>> {
        let roots = match self {
            Tree::Head(ord) => {
                let entry = manifest.volumes.iter().find(|v| v.ord == ord);
                entry.map(|v| v.l2p_shard_roots.to_vec())
            }
            Tree::Snapshot(id) => manifest.find_snapshot(id).map(|s| s.l2p_shard_roots.to_vec()),
        };
        roots.ok_or_else(|| {
            MetaDbError::Corruption(format!("{self:?} left the manifest during a drop"))
        })
    }
}

/// The trees that can share L2P pages with volume `ord`'s: none, unless it was
/// cloned or is a clone itself. Sharing then reaches any volume of which that
/// is true (promotion erases who came from whom, the flags are sticky).
fn relatives(manifest: &Manifest, ord: VolumeOrdinal) -> Option<Vec<Tree>> {
    let related: Vec<VolumeOrdinal> = manifest
        .volumes
        .iter()
        .filter(|v| v.flags & (VOLUME_FLAG_CLONE_LINEAGE | VOLUME_FLAG_CLONE_SOURCE) != 0)
        .map(|v| v.ord)
        .collect();
    let snapshots = manifest.snapshots.iter();
    let snapshots = snapshots.filter(|s| related.contains(&s.vol_ord)).map(|s| s.id);
    related.contains(&ord).then(|| {
        let heads = related.iter().map(|&ord| Tree::Head(ord));
        heads.chain(snapshots.map(Tree::Snapshot)).collect()
    })
}

/// The pages only `dying` holds, kept current while the live trees move on.
struct ExclusivePages {
    dying: Tree,
    survivors: Vec<Tree>,
    /// Per-shard roots at the last [`Self::advance`]: `dying`, then `survivors`.
    seen: Option<Vec<Vec<PageId>>>,
    pages: PageSet,
}

impl ExclusivePages {
    fn new(dying: Tree, survivors: Vec<Tree>) -> Self {
        Self {
            dying,
            survivors,
            seen: None,
            pages: PageSet::default(),
        }
    }

    fn trees(&self) -> impl Iterator<Item = Tree> + '_ {
        std::iter::once(self.dying).chain(self.survivors.iter().copied())
    }

    fn roots(&self, manifest: &Manifest) -> Result<Vec<Vec<PageId>>> {
        self.trees().map(|tree| tree.roots(manifest)).collect()
    }

    /// Move on to the roots `now`. Returns the pages the survivors let go since
    /// the last call (all of them on the first).
    fn advance(&mut self, cache: &PageCache, now: Vec<Vec<PageId>>) -> Result<PageSet> {
        let fresh = match &self.seen {
            None => {
                let survivors = now[1..].iter().map(|now| Survivor { was: now, now });
                exclusive_l2p_pages(cache, &now[0], &survivors.collect::<Vec<_>>(), Walk::Full)?
            }
            Some(was) => {
                if was[0] != now[0] {
                    // No survivor can hold a page the dying volume wrote since:
                    // that takes a snapshot, and those wait for this drop.
                    let only_in = |tree: &[PageId], other: &[PageId]| {
                        let other = Survivor { was: other, now: other };
                        exclusive_l2p_pages(cache, tree, &[other], Walk::Full)
                    };
                    self.pages.subtract(&only_in(&was[0], &now[0])?);
                    self.pages.union_with(&only_in(&now[0], &was[0])?);
                }
                let survivors = was[1..].iter().zip(&now[1..]);
                let survivors = survivors.map(|(was, now)| Survivor { was, now });
                let survivors: Vec<_> = survivors.collect();
                let mut fresh = exclusive_l2p_pages(cache, &now[0], &survivors, Walk::Changes)?;
                fresh.subtract(&self.pages);
                fresh
            }
        };
        self.pages.union_with(&fresh);
        self.seen = Some(now);
        Ok(fresh)
    }
}

struct SnapshotDrop {
    entry: SnapshotEntry,
    volume: Arc<Volume>,
    trees: ExclusivePages,
    /// Pages may be shared beyond the volume, which its dead lists do not see.
    related: bool,
    heir: Option<SnapshotId>,
    /// `created_lsn` of the volume's other snapshots, ascending.
    others: Vec<Lsn>,
    /// How much of the heir's dead list has been merged.
    heir_chain: Anchors,
    merged: Anchors,
    keep: Vec<DeadRecord>,
    keeps: PageSet,
    frees: PageSet,
}

#[derive(Default)]
struct Chain {
    anchors: Anchors,
    /// Newest first.
    segments: Vec<SegmentInfo>,
}

struct VolumeDrop {
    trees: ExclusivePages,
    chains: [Chain; 4],
}

/// The page types of [`chains_in_ram`] / [`chains_in`].
const CHAIN_TYPES: [PageType; 4] = [
    PageType::DeadListSegment,
    PageType::DeadListSegment,
    PageType::LiveListSegment,
    PageType::LiveListSegment,
];

fn chains_in(v: &VolumeEntry) -> [Anchors; 4] {
    [
        (v.dead_list_head_pid, v.dead_list_tail_pid),
        (v.page_dead_list_head_pid, v.page_dead_list_tail_pid),
        (v.page_live_list_head_pid, v.page_live_list_tail_pid),
        (v.promoted_log_head_pid, v.promoted_log_tail_pid),
    ]
}

fn chains_in_ram(v: &Volume) -> [Anchors; 4] {
    [
        (&v.dead_list_head_pid, &v.dead_list_tail_pid),
        (&v.page_dead_list_head_pid, &v.page_dead_list_tail_pid),
        (&v.page_live_list_head_pid, &v.page_live_list_tail_pid),
        (&v.promoted_log_head_pid, &v.promoted_log_tail_pid),
    ]
    .map(|(head, tail)| (head.load(Ordering::Acquire), tail.load(Ordering::Acquire)))
}

fn segment_pages(segment: &SegmentInfo) -> std::ops::Range<PageId> {
    segment.page_id..segment.page_id + PageId::from(segment.seg_page_count)
}

/// Does dropping a snapshot free a page that lived over `[birth, death)`, a
/// record of its heir's dead list? Only if none of the volume's other
/// snapshots, `others`, was taken in between.
fn dl_record_freed(others: &[Lsn], birth: Lsn, death: Lsn) -> bool {
    let next = others.partition_point(|&created| created < birth);
    others.get(next).is_none_or(|&created| created >= death)
}

/// `claimed` would be freed, `exclusive` is what no other tree holds.
fn check_same_pages(
    dying: Tree,
    source: &str,
    claimed: &PageSet,
    exclusive: &PageSet,
) -> Result<()> {
    let mut premature = claimed.clone();
    premature.subtract(exclusive);
    let mut missing = exclusive.clone();
    missing.subtract(claimed);
    if premature.is_empty() && missing.is_empty() {
        return Ok(());
    }
    let sample = |pages: &PageSet| pages.iter().take(16).collect::<Vec<_>>();
    Err(MetaDbError::Corruption(format!(
        "drop of {dying:?}: the {source} names {} page(s) another tree holds (PREMATURE FREE) \
         {:?} and omits {} page(s) no other tree holds (COMPLETENESS HOLE) {:?}",
        premature.len(),
        sample(&premature),
        missing.len(),
        sample(&missing),
    )))
}

impl Db {
    /// Drop snapshot `id`, freeing the L2P pages only it holds. `None` if there
    /// is no such snapshot. Returns once the drop is durable.
    ///
    /// Commits run on except while the drop is published (see the module
    /// documentation); then it waits for open [`SnapshotView`]s.
    ///
    /// With authoritative refcounts what only this snapshot still maps is given
    /// up first (`snapshot_release.rs`), in steps of their own. A failure or
    /// crash after the first of them leaves a snapshot that can only be dropped
    /// again, which picks up where it stopped. Refused while a volume cloned
    /// from the snapshot exists.
    pub fn drop_snapshot(&self, id: SnapshotId) -> Result<Option<DropReport>> {
        let mut freed = Vec::new();
        let report = self.drop_snapshot_with(id, &mut |batch| {
            freed.extend(batch.into_iter().map(|(pba, _)| pba));
            Ok(())
        })?;
        Ok(report.map(|report| DropReport {
            freed_pbas: freed,
            ..report
        }))
    }

    /// [`drop_snapshot`](Self::drop_snapshot), handing `on_freed` the blocks
    /// nothing refers to any more instead of collecting them for the report.
    pub fn drop_snapshot_with(
        &self,
        id: SnapshotId,
        on_freed: OnFreed,
    ) -> Result<Option<DropReport>> {
        self.release_snapshot(id, on_freed)?;
        // Planning starts with a sync cycle, for which the other lifecycle ops
        // wait: work off the backlog before that.
        self.flush_with_gate(FlushKind::Forced)?;
        let (frees, pages_freed) = {
            let _op_guard = self.lifecycle_op_lock.lock();
            if self.rc_authoritative_reclaim {
                // Nothing to release, nothing that kept new clones away.
                self.refuse_if_cloned(id)?;
            }
            let Some(mut plan) = self.plan_snapshot_drop(id)? else {
                return Ok(None);
            };
            match self.publish_snapshot_drop(&mut plan) {
                Ok(frees) => (frees, plan.trees.pages.len()),
                Err(err) => {
                    // A failed sync cycle may have published: then nothing may
                    // be reused before a restart tells.
                    if self.sync_poison_error().is_none() {
                        let unused: Vec<PageId> = plan.keeps.iter().collect();
                        self.page_store
                            .free_parked(&unused, self.last_applied_lsn_best_effort())?;
                    }
                    return Err(err);
                }
            }
        };
        // No new view can find the snapshot; wait for the ones that did.
        drop(self.snapshot_views.write());
        self.free_dropped_pages(&frees)?;
        Ok(Some(DropReport {
            snapshot_id: id,
            pages_freed,
            freed_pbas: Vec::new(),
        }))
    }

    /// Drop volume `vol_ord`. Refuses the bootstrap volume (ord 0), a volume
    /// with live snapshots and one with an unpromoted clone; `None` if there is
    /// no such volume. Returns once the drop is durable.
    pub fn drop_volume(&self, vol_ord: VolumeOrdinal) -> Result<Option<DropVolumeReport>> {
        if vol_ord == BOOTSTRAP_VOLUME_ORD {
            return Err(MetaDbError::InvalidArgument(
                "cannot drop the bootstrap volume (ord=0)".into(),
            ));
        }
        self.flush_with_gate(FlushKind::Forced)?; // As in `drop_snapshot`.
        let (frees, pages_freed, freed_pbas) = {
            let _op_guard = self.lifecycle_op_lock.lock();
            let Some(volume) = self.droppable_volume(vol_ord)? else {
                return Ok(None);
            };
            let mut plan = {
                let manifest_state = self.manifest_state.lock();
                let survivors = relatives(&manifest_state.manifest, vol_ord).unwrap_or_default();
                let survivors = survivors.into_iter().filter(|&t| t != Tree::Head(vol_ord));
                VolumeDrop {
                    trees: ExclusivePages::new(Tree::Head(vol_ord), survivors.collect()),
                    chains: Default::default(),
                }
            };
            let _hold = self.page_store.epoch().hold();
            self.plan_in_rounds(|| self.advance_volume_drop(&mut plan))?;

            let _drop_guard = self.drop_gate.write();
            self.flush_with_gate(FlushKind::Forced)?;
            self.advance_volume_drop(&mut plan)?;
            self.check_settled(&plan.trees)?;
            self.faults.inject(FaultPoint::DropBeforePublish)?;
            #[cfg(debug_assertions)]
            self.check_volume_drop(&volume, &plan.trees.pages)?;
            let mut attempt = 1;
            let frees = loop {
                let mut frees = plan.trees.pages.clone();
                for chain in &plan.chains {
                    frees.extend(chain.segments.iter().flat_map(segment_pages));
                }
                let change = Change::Volume {
                    volume: volume.clone(),
                    chains: plan.chains.each_ref().map(|chain| chain.anchors),
                };
                let done = self.publish_drop(change, frees, PageSet::default())?;
                match done.state {
                    PublishState::Published => break done.frees,
                    _ if attempt < PUBLISH_ATTEMPTS => attempt += 1,
                    _ => {
                        return Err(MetaDbError::InvalidArgument(format!(
                            "drop_volume {vol_ord}: its segment chains keep moving; retry"
                        )));
                    }
                }
                self.advance_volume_drop(&mut plan)?;
            };
            let promoted = &plan.chains[3];
            let freed_pbas = if promoted.segments.is_empty() || self.rc_authoritative_reclaim {
                Vec::new()
            } else {
                self.undo_promotion(promoted.anchors.1)?
            };
            (frees, plan.trees.pages.len(), freed_pbas)
        };
        self.free_dropped_pages(&frees)?;
        Ok(Some(DropVolumeReport {
            vol_ord,
            pages_freed,
            freed_pbas,
        }))
    }

    fn droppable_volume(&self, vol_ord: VolumeOrdinal) -> Result<Option<Arc<Volume>>> {
        let manifest_state = self.manifest_state.lock();
        let manifest = &manifest_state.manifest;
        // Snapshots of the volume would outlive the trees they were taken from.
        if manifest.snapshots.iter().any(|s| s.vol_ord == vol_ord) {
            return Err(MetaDbError::InvalidArgument(format!(
                "cannot drop volume {vol_ord} with live snapshots"
            )));
        }
        // An unpromoted clone relies on this volume's lineage to keep the
        // blocks it shares; `parent_vol_ord` is cleared once promotion has
        // counted them for the clone itself.
        let mut volumes = manifest.volumes.iter();
        if let Some(child) = volumes.find(|v| v.parent_vol_ord == Some(vol_ord)) {
            return Err(MetaDbError::InvalidArgument(format!(
                "cannot drop volume {vol_ord} with descendant clone {} pending promotion \
                 (parent_vol_ord still set)",
                child.ord
            )));
        }
        drop(manifest_state);
        Ok(self.volumes.read().get(&vol_ord).cloned())
    }

    fn plan_snapshot_drop(&self, id: SnapshotId) -> Result<Option<SnapshotDrop>> {
        let manifest_state = self.manifest_state.lock();
        let manifest = &manifest_state.manifest;
        let Some(entry) = manifest.find_snapshot(id).cloned() else {
            return Ok(None);
        };
        // `id` breaks the tie of two snapshots with no commit between them.
        let age = |s: &SnapshotEntry| (s.created_lsn, s.id);
        let siblings = manifest.snapshots.iter();
        let siblings: Vec<&SnapshotEntry> = siblings
            .filter(|s| s.vol_ord == entry.vol_ord && s.id != id)
            .collect();
        let older = siblings.iter().filter(|s| age(s) < age(&entry));
        let older = older.max_by_key(|s| age(s)).map(|s| s.id);
        let younger = siblings.iter().filter(|s| age(s) > age(&entry));
        let heir = younger.min_by_key(|s| age(s)).map(|s| s.id);
        let mut others: Vec<Lsn> = siblings.iter().map(|s| s.created_lsn).collect();
        others.sort_unstable();

        let relatives = relatives(manifest, entry.vol_ord);
        let related = relatives.is_some();
        // A page stays in the head from its birth to its death, so one that any
        // other tree of the volume holds is in one of the two neighbours.
        let survivors = relatives.unwrap_or_else(|| {
            let next = heir.map_or(Tree::Head(entry.vol_ord), Tree::Snapshot);
            older.map(Tree::Snapshot).into_iter().chain([next]).collect()
        });
        let survivors = survivors.into_iter().filter(|&t| t != Tree::Snapshot(id));
        let trees = ExclusivePages::new(Tree::Snapshot(id), survivors.collect());
        drop(manifest_state);

        let own_chain = (NULL_PAGE, entry.page_dead_list_tail_pid);
        let (own, _) = self.chain_segments(PageType::DeadListSegment, own_chain, NULL_PAGE)?;
        let mut frees = PageSet::default();
        if entry.l2p_roots_page != NULL_PAGE {
            frees.insert(entry.l2p_roots_page);
        }
        Ok(Some(SnapshotDrop {
            volume: self.volume(entry.vol_ord)?,
            trees,
            related,
            heir,
            others,
            heir_chain: (NULL_PAGE, NULL_PAGE),
            // What the snapshot kept for older ones becomes the oldest part of
            // the heir's dead list as it is.
            merged: (own.last().map_or(NULL_PAGE, |s| s.page_id), own_chain.1),
            keep: Vec::new(),
            keeps: PageSet::default(),
            frees,
            entry,
        }))
    }

    /// On error `plan.keeps` holds what is left to free.
    fn publish_snapshot_drop(&self, plan: &mut SnapshotDrop) -> Result<PageSet> {
        let _hold = self.page_store.epoch().hold();
        self.plan_in_rounds(|| self.advance_snapshot_drop(plan))?;

        let _drop_guard = self.drop_gate.write();
        self.flush_with_gate(FlushKind::Forced)?;
        self.advance_snapshot_drop(plan)?;
        self.check_settled(&plan.trees)?;
        self.faults.inject(FaultPoint::DropBeforePublish)?;
        #[cfg(debug_assertions)]
        self.check_exclusive_pages(plan.trees.dying, &plan.trees.pages)?;
        let mut frees = std::mem::take(&mut plan.frees);
        frees.union_with(&plan.trees.pages);
        let change = Change::Snapshot {
            id: plan.entry.id,
            volume: plan.volume.clone(),
            heir: plan.heir,
            heir_chain: plan.heir_chain,
            merged: plan.merged,
        };
        let done = self.publish_drop(change, frees, std::mem::take(&mut plan.keeps))?;
        if done.state != PublishState::Published {
            plan.keeps = done.keeps;
            return Err(MetaDbError::Corruption(format!(
                "drop_snapshot {}: the head's page dead list moved with commits stopped",
                plan.entry.id
            )));
        }
        Ok(done.frees)
    }

    /// Run `round` after a sync cycle until it finds little to do: at least
    /// twice, as the first has everything to read.
    fn plan_in_rounds(&self, mut round: impl FnMut() -> Result<()>) -> Result<()> {
        for n in 1..=MAX_ROUNDS {
            self.flush_with_gate(FlushKind::Forced)?;
            let started = Instant::now();
            round()?;
            if n > 1 && started.elapsed() < ROUND_GOAL {
                break;
            }
        }
        Ok(())
    }

    fn advance_snapshot_drop(&self, plan: &mut SnapshotDrop) -> Result<()> {
        // Trees and dead list from one manifest: each accounts for the other.
        let (roots, heir_chain) = {
            let manifest_state = self.manifest_state.lock();
            let manifest = &manifest_state.manifest;
            let heir_chain = match plan.heir {
                Some(heir) => {
                    let heir = manifest.find_snapshot(heir);
                    heir.map(|s| (NULL_PAGE, s.page_dead_list_tail_pid))
                }
                None => {
                    let mut volumes = manifest.volumes.iter();
                    let entry = volumes.find(|v| v.ord == plan.volume.ord);
                    entry.map(|v| (v.page_dead_list_head_pid, v.page_dead_list_tail_pid))
                }
            };
            (plan.trees.roots(manifest)?, heir_chain)
        };
        let heir_chain = heir_chain.ok_or_else(|| {
            MetaDbError::Corruption("the heir left the manifest during a drop".into())
        })?;
        let let_go = plan.trees.advance(&self.page_cache, roots)?;
        let died = self.merge_heir_chain(plan, heir_chain)?;
        // With authoritative refcounts clones hold no page that a snapshot of the
        // volume does not hold too (`clone_cow_pinners_from`), so the dead list
        // tells the same. But older versions listed pages they kept for unrelated
        // clones, which nothing holds, so outside tests this is no error.
        let is_test = cfg!(any(test, debug_assertions));
        let is_exact = !plan.related || (is_test && self.rc_authoritative_reclaim);
        if !is_exact {
            return Ok(());
        }
        check_same_pages(plan.trees.dying, "page dead list", &died, &let_go)
    }

    /// Append to `plan.merged` the records of the heir's dead list that some
    /// other snapshot still needs, from where the last round stopped up to
    /// `heir_chain`. Returns the pages of the others.
    fn merge_heir_chain(&self, plan: &mut SnapshotDrop, heir_chain: Anchors) -> Result<PageSet> {
        let mut died = PageSet::default();
        let is_clone = plan.volume.flags.load(Ordering::Relaxed) & VOLUME_FLAG_CLONE_LINEAGE != 0;
        let inherited = is_clone.then_some(plan.volume.branched_at_lsn);
        let read_to = plan.heir_chain.1;
        let (segments, joined) =
            self.chain_segments(PageType::DeadListSegment, heir_chain, read_to)?;
        if read_to != NULL_PAGE && !joined {
            return Err(MetaDbError::Corruption(format!(
                "page dead list {heir_chain:?} no longer contains segment {read_to}"
            )));
        }
        for segment in segments.iter().rev() {
            let pids: Vec<PageId> = segment_pages(segment).collect();
            let pages = self.page_store.read_pages(&pids)?;
            let payloads: Vec<&[u8]> = pages.iter().map(|page| &page.payload()[..]).collect();
            for record in crate::deadlist::read_segment_records(payloads[0], &payloads[1..])? {
                if dl_record_freed(&plan.others, record.birth_lsn, record.death_lsn) {
                    // What a clone inherited is its source snapshot's.
                    if inherited.is_none_or(|lsn| record.birth_lsn > lsn) {
                        died.insert(record.pba);
                    }
                    continue;
                }
                plan.keep.push(record);
                if plan.keep.len() == MERGED_SEGMENT_RECORDS {
                    self.write_merged_segment(plan)?;
                }
            }
            plan.frees.extend(pids);
        }
        if !segments.is_empty() {
            self.write_merged_segment(plan)?;
            self.page_store.sync()?;
        }
        plan.heir_chain = heir_chain;
        Ok(died)
    }

    fn write_merged_segment(&self, plan: &mut SnapshotDrop) -> Result<()> {
        let records = std::mem::take(&mut plan.keep);
        if records.is_empty() {
            return Ok(());
        }
        let page_count = crate::deadlist::segment_pages_for(records.len());
        let start = self.page_store.allocate_run(page_count)?;
        let run: PageSet = (start..start + page_count as PageId).collect();
        self.page_store.park(&run);
        plan.keeps.union_with(&run);
        let generation = *self.last_applied_lsn.lock();
        let pages = crate::deadlist::build_segment_pages(
            start,
            &records,
            plan.merged.1,
            generation,
            self.page_store.seal_epoch(),
        );
        let pages = pages.into_iter().map(|(pid, page)| (pid, Arc::new(page)));
        self.page_store.write_sealed_page_runs(pages.collect())?;
        if plan.merged.0 == NULL_PAGE {
            plan.merged.0 = start;
        }
        plan.merged.1 = start;
        Ok(())
    }

    fn advance_volume_drop(&self, plan: &mut VolumeDrop) -> Result<()> {
        let (roots, anchors) = {
            let manifest_state = self.manifest_state.lock();
            let manifest = &manifest_state.manifest;
            let mut volumes = manifest.volumes.iter();
            let entry = volumes.find(|v| Tree::Head(v.ord) == plan.trees.dying);
            (plan.trees.roots(manifest)?, entry.map(chains_in))
        };
        plan.trees.advance(&self.page_cache, roots)?;
        let chains = plan.chains.iter_mut().zip(CHAIN_TYPES);
        for ((chain, page_type), anchors) in chains.zip(anchors.into_iter().flatten()) {
            self.follow_chain(chain, page_type, anchors)?;
        }
        Ok(())
    }

    /// Bring `chain` up to `anchors`, reading only the segments it lacks.
    fn follow_chain(&self, chain: &mut Chain, page_type: PageType, anchors: Anchors) -> Result<()> {
        if anchors == chain.anchors {
            return Ok(());
        }
        let (mut segments, joined) = self.chain_segments(page_type, anchors, chain.anchors.1)?;
        if joined {
            // The head may have moved up within the known part.
            let oldest = chain.segments.iter().position(|s| s.page_id == anchors.0);
            let oldest = oldest.ok_or_else(|| {
                MetaDbError::Corruption(format!("segment chain {anchors:?} does not reach its head"))
            })?;
            segments.extend(chain.segments.drain(..=oldest));
        }
        *chain = Chain { anchors, segments };
        Ok(())
    }

    /// The segments of a chain from its tail back to its head, newest first, or
    /// back to (without) `known` if that comes first; then the flag is set.
    /// Without a head the chain ends at the segment that has no older one.
    fn chain_segments(
        &self,
        page_type: PageType,
        (head, tail): Anchors,
        known: PageId,
    ) -> Result<(Vec<SegmentInfo>, bool)> {
        let mut segments = Vec::new();
        let mut cur = tail;
        while cur != known {
            if cur == NULL_PAGE {
                if tail == NULL_PAGE {
                    break;
                }
                return Err(MetaDbError::Corruption(format!(
                    "segment chain from {tail} ends before its head {head}"
                )));
            }
            let page = self.page_store.read_page(cur)?;
            let actual = page.header()?.page_type;
            if actual != page_type {
                return Err(MetaDbError::Corruption(format!(
                    "segment chain page {cur} is a {actual:?}, expected {page_type:?}"
                )));
            }
            let (older, seg_page_count) = if page_type == PageType::DeadListSegment {
                let header = crate::deadlist::SegmentHeader::decode(page.payload())?;
                (header.prev_seg_pid, header.seg_page_count)
            } else {
                let header = crate::livelist::SegmentHeader::decode(page.payload())?;
                (header.prev_seg_pid, header.seg_page_count)
            };
            segments.push(SegmentInfo {
                page_id: cur,
                seg_page_count,
            });
            if cur == head {
                return Ok((segments, false));
            }
            cur = older;
        }
        Ok((segments, cur == known && tail != NULL_PAGE))
    }

    /// The plan was made from the manifest; it is final only if the trees in
    /// memory are the same, and no failed commit left them half-changed.
    fn check_settled(&self, trees: &ExclusivePages) -> Result<()> {
        if let Some(err) = self.commit_poison_error() {
            return Err(err);
        }
        for (tree, seen) in trees.trees().zip(trees.seen.iter().flatten()) {
            let Tree::Head(ord) = tree else { continue };
            let volume = self.volume(ord)?;
            let roots = volume.shards.iter().map(|shard| shard.tree.read().root());
            if !roots.eq(seen.iter().copied()) {
                return Err(MetaDbError::Corruption(format!(
                    "volume {ord} has unpublished L2P changes after a sync with commits stopped"
                )));
            }
        }
        Ok(())
    }

    /// Have a sync cycle publish the drop. The caller holds `drop_gate.write`.
    /// Comes back `Published`, or `Refused` with nothing changed.
    fn publish_drop(&self, change: Change, frees: PageSet, keeps: PageSet) -> Result<PendingDrop> {
        *self.pending_drop.lock() = Some(PendingDrop {
            change,
            frees,
            keeps,
            state: PublishState::Queued,
        });
        let flushed = self.flush_with_gate(FlushKind::Forced);
        let done = self.pending_drop.lock().take();
        flushed?;
        done.filter(|drop| {
            matches!(
                drop.state,
                PublishState::Published | PublishState::Refused
            )
        })
        .ok_or_else(|| MetaDbError::Corruption("no sync cycle processed the drop".into()))
    }

    /// First step of a sync cycle's `apply_gate.write` window: is the queued
    /// drop still what was planned? `appends` are the chains this cycle grows.
    pub(super) fn admit_pending_drop(
        &self,
        appends: impl Iterator<Item = (VolumeOrdinal, DeadListKind)>,
    ) {
        let mut pending = self.pending_drop.lock();
        // One cycle decides: the next can start before the caller has woken up.
        let queued = |drop: &&mut PendingDrop| drop.state == PublishState::Queued;
        let Some(drop) = pending.as_mut().filter(queued) else {
            return;
        };
        let mut appends = appends;
        let planned = match &drop.change {
            // The dead list of a snapshot never changes.
            Change::Snapshot { heir: Some(_), .. } => true,
            Change::Snapshot {
                volume, heir_chain, ..
            } => {
                chains_in_ram(volume)[1] == *heir_chain
                    && !appends.any(|chain| chain == (volume.ord, DeadListKind::Page))
            }
            Change::Volume { volume, chains } => {
                chains_in_ram(volume) == *chains && !appends.any(|(ord, _)| ord == volume.ord)
            }
        };
        if !planned {
            drop.state = PublishState::Refused;
            return;
        }
        drop.state = PublishState::Admitted;
        if let Change::Volume { volume, .. } = &drop.change {
            // The cycle leaves volumes that are gone out of its manifest.
            self.volumes.write().remove(&volume.ord);
        }
    }

    /// Edit the manifest this cycle is about to commit. A cycle that fails
    /// after this leaves the edit in memory, where a background manifest commit
    /// can still publish it, so the pages change sides in the same step.
    pub(super) fn apply_pending_drop(&self, manifest: &mut Manifest) {
        let pending = self.pending_drop.lock();
        let Some(drop) = pending.as_ref() else { return };
        if drop.state != PublishState::Admitted {
            return;
        }
        if let Change::Snapshot {
            id,
            volume,
            heir,
            merged,
            ..
        } = &drop.change
        {
            manifest.snapshots.retain(|s| s.id != *id);
            if let Some(heir) = heir {
                for s in manifest.snapshots.iter_mut().filter(|s| s.id == *heir) {
                    s.page_dead_list_tail_pid = merged.1;
                }
            } else {
                for v in manifest.volumes.iter_mut().filter(|v| v.ord == volume.ord) {
                    (v.page_dead_list_head_pid, v.page_dead_list_tail_pid) = *merged;
                }
            }
        }
        self.page_store.park(&drop.frees);
        self.page_store.unpark(&drop.keeps);
    }

    /// `manifest` with the drop is durable; still inside the window.
    pub(super) fn finish_pending_drop(&self, manifest: &Manifest) {
        let mut pending = self.pending_drop.lock();
        let Some(drop) = pending.as_mut() else { return };
        if drop.state != PublishState::Admitted {
            return;
        }
        match &drop.change {
            Change::Snapshot {
                volume,
                heir,
                merged,
                ..
            } => {
                if heir.is_none() {
                    let (head, tail) = *merged;
                    volume.page_dead_list_head_pid.store(head, Ordering::Release);
                    volume.page_dead_list_tail_pid.store(tail, Ordering::Release);
                }
                self.recompute_snap_info(manifest, volume.ord);
            }
            Change::Volume { volume, .. } => self.forget_snap_info(volume.ord),
        }
        drop.state = PublishState::Published;
    }

    /// Return the pages of a published drop. After an error or a crash the rest
    /// stays out of use until a restart, which finds them free.
    fn free_dropped_pages(&self, pages: &PageSet) -> Result<()> {
        self.faults.inject(FaultPoint::DropPublishedBeforeFree)?;
        let generation = *self.last_applied_lsn.lock();
        let mut pages = pages.iter();
        loop {
            let batch: Vec<PageId> = pages.by_ref().take(FREE_BATCH_PAGES).collect();
            if batch.is_empty() {
                break;
            }
            self.page_store.free_parked(&batch, generation)?;
            self.reclaim_freed_pages_budget(FREE_BATCH_PAGES)?;
            self.faults.inject(FaultPoint::DropMidFree)?;
        }
        // Dead-list segments a snapshot pinned may be free to go now.
        self.notify_async_reclaim();
        Ok(())
    }

    /// Take back the refcounts promotion added for a dropped clone, one per
    /// record of the log at `log_tail`. Returns the blocks that brought to zero
    /// and no other tree maps. Without `rc_authoritative_reclaim` nothing else
    /// would; with it the owner has already released the clone's mappings.
    ///
    /// Runs after the publish: a crash in between leaves refcounts too high,
    /// before it they would be too low for a clone that is still there. Reads
    /// every other tree, leaves included, with commits stopped.
    fn undo_promotion(&self, log_tail: PageId) -> Result<Vec<Pba>> {
        let log =
            crate::livelist::read_chain_records(log_tail, |pid| self.page_store.read_page(pid))?;
        let promoted = log
            .into_iter()
            .filter(|r| r.kind == crate::livelist::LiveKind::Alloc)
            .map(|r| (r.pid, -1));
        let promoted: Vec<(Pba, i64)> = promoted.collect();
        let roots = self.roots_of_all_trees(None);
        let mapped =
            crate::verify::reachable_l2p_head_pbas(&self.page_store, &self.page_cache, &roots)?;
        let mut freed = self.stage_rc_deltas_gated(&promoted)?;
        freed.retain(|pba| !mapped.contains(pba));
        self.flush_with_gate(FlushKind::Forced)?;
        Ok(freed)
    }

    fn roots_of_all_trees(&self, except: Option<Tree>) -> Vec<PageId> {
        let manifest_state = self.manifest_state.lock();
        let manifest = &manifest_state.manifest;
        let heads = manifest.volumes.iter();
        let heads = heads.map(|v| (Tree::Head(v.ord), &v.l2p_shard_roots));
        let snapshots = manifest.snapshots.iter();
        let snapshots = snapshots.map(|s| (Tree::Snapshot(s.id), &s.l2p_shard_roots));
        let trees = heads.chain(snapshots).filter(|(tree, _)| Some(*tree) != except);
        trees.flat_map(|(_, roots)| roots.iter().copied()).collect()
    }
}

/// Full walks over every tree there is, leaves included: what the plan is
/// checked against in debug builds.
#[cfg(any(test, debug_assertions))]
impl Db {
    /// `pages` is all `dying` holds and no other tree does, related or not.
    pub(super) fn check_exclusive_pages(&self, dying: Tree, pages: &PageSet) -> Result<()> {
        let roots = dying.roots(&self.manifest_state.lock().manifest)?;
        let others = self.roots_of_all_trees(Some(dying));
        let others = verify::reachable_l2p_pages(&self.page_store, &others)?;
        let mut exclusive = verify::reachable_l2p_pages(&self.page_store, &roots)?;
        exclusive.subtract(&others);
        check_same_pages(dying, "plan", pages, &exclusive)
    }

    fn check_volume_drop(&self, volume: &Volume, pages: &PageSet) -> Result<()> {
        self.check_exclusive_pages(Tree::Head(volume.ord), pages)?;
        if volume.flags.load(Ordering::Relaxed) & VOLUME_FLAG_CLONE_LINEAGE == 0 {
            return Ok(());
        }
        let read = |pid| self.page_store.read_page(pid);
        let tail = volume.page_live_list_tail_pid.load(Ordering::Acquire);
        let mut live = crate::livelist::read_chain_records(tail, read)?;
        live.extend(volume.page_live_list.peek());
        let freed: Result<Vec<(PageId, Lsn)>> = pages
            .iter()
            .map(|pid| Ok((pid, read(pid)?.birth_lsn())))
            .collect();
        self.check_clone_livelist(volume.ord, volume.branched_at_lsn, &freed?, live)
    }

    /// The pages of `freed` a clone wrote for itself (born after the branch)
    /// are the live allocations of its livelist that no other tree holds. The
    /// livelist is an independent record of the same events.
    pub(super) fn check_clone_livelist(
        &self,
        vol_ord: VolumeOrdinal,
        branched_at_lsn: Lsn,
        freed: &[(PageId, Lsn)],
        live_records: Vec<crate::livelist::LiveRecord>,
    ) -> Result<()> {
        let others = self.roots_of_all_trees(Some(Tree::Head(vol_ord)));
        let others = verify::reachable_l2p_pages(&self.page_store, &others)?;
        let logged: HashSet<(PageId, Lsn)> = crate::livelist::live_allocs(live_records)?
            .iter()
            .filter(|r| !others.contains(r.pid))
            .map(|r| (r.pid, r.birth_lsn))
            .collect();
        let private = freed.iter().filter(|(_, birth)| *birth > branched_at_lsn);
        let private: HashSet<(PageId, Lsn)> = private.copied().collect();
        if logged == private {
            return Ok(());
        }
        let over: Vec<_> = logged.difference(&private).collect();
        let under: Vec<_> = private.difference(&logged).collect();
        Err(MetaDbError::Corruption(format!(
            "drop_volume {vol_ord} (clone, B={branched_at_lsn}): the page livelist disagrees with \
             the pages freed. over-logged: {over:?}; under-logged: {under:?}"
        )))
    }
}
