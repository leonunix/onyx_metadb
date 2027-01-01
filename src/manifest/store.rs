use crate::cache::PageCache;

use super::catalog::{self, CatalogKind};
use super::*;

/// Owns the two manifest slots and orchestrates alternating commits.
///
/// v23: also owns the two catalog chains (volume catalog + snapshot table) of
/// EACH slot. The chains are double-buffered alongside the manifest slots — a
/// commit rewrites only the target slot's chains in place (reusing their pids,
/// growing/shrinking continuations) and the target slot's body. The other
/// slot's body + chains are never touched, so the previous generation stays
/// fully intact. See [`ManifestStore::commit`].
pub struct ManifestStore {
    page_store: Arc<PageStore>,
    /// Invalidated for a trailing catalog page before it is handed back to the
    /// allocator (on shrink), so a recycled pid can't surface a stale cached
    /// page.
    page_cache: Arc<PageCache>,
    sequence: u64,
    /// Slot the next commit will write to. Toggled on every successful
    /// commit so the other slot always retains the previous durable
    /// generation.
    next_slot: PageId,
    /// Per-slot volume-catalog chain pids (head first). Index 0 =
    /// [`MANIFEST_PAGE_A`], 1 = [`MANIFEST_PAGE_B`]. Reused in place when that
    /// slot is committed; seeded from disk for both slots at open.
    slot_volume_chain: [Vec<PageId>; 2],
    /// Per-slot snapshot-table chain pids (head first); mirror of
    /// [`slot_volume_chain`](Self::slot_volume_chain).
    slot_snapshot_chain: [Vec<PageId>; 2],
    /// Per-slot persisted free-list bitmap RUN pids (contiguous, `[start,
    /// start+capacity)`, including the growth reserve). Reused in place across
    /// commits; relocated (geometric grow) only when the bitmap outgrows the
    /// reserve. Empty on the file path (the bitmap is device-only) and until the
    /// first device commit.
    slot_free_list_run: [Vec<PageId>; 2],
    /// How many pages of each of those have nothing written to them, at the end.
    slot_free_list_reserve: [usize; 2],
    /// Pids the next commit's manifest does not reference and no restart
    /// needs (set by the checkpoint via [`Self::stage_free_after_restart`],
    /// consumed by [`Self::prepare_commit`]): persisted as free with it.
    next_commit_restart_free: Vec<PageId>,
    faults: Arc<FaultController>,
}

/// Latest valid manifest slot loaded from disk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedManifest {
    pub slot: PageId,
    pub sequence: u64,
    pub manifest: Manifest,
}

/// Immutable output of the expensive half of a manifest commit.
///
/// Catalog and free-list pages are already durable. Publishing this generation
/// only writes and syncs the single manifest slot page, then advances the
/// in-memory double-buffer bookkeeping.
pub(crate) struct PreparedManifestCommit {
    new_sequence: u64,
    target_slot: PageId,
    generation: Lsn,
    manifest_page: Page,
    volume_chain: Vec<PageId>,
    snapshot_chain: Vec<PageId>,
    free_list_run: Vec<PageId>,
    volume_free: Vec<PageId>,
    snapshot_free: Vec<PageId>,
    free_list_free: Vec<PageId>,
    /// The saved bitmap and the high-water mark it goes up to.
    free_bitmap: (u64, Vec<u8>),
    is_device: bool,
}

/// Post-durable garbage left by a manifest catalog/free-bitmap chain shrink.
/// The referenced pages belong to the just-overwritten (older) slot and can be
/// queued for epoch reclaim after the apply gate is released.
pub(crate) struct PublishedManifestCleanup {
    generation: Lsn,
    pages: Vec<PageId>,
}

fn slot_index(slot: PageId) -> usize {
    if slot == MANIFEST_PAGE_A { 0 } else { 1 }
}

fn other_slot(slot: PageId) -> PageId {
    if slot == MANIFEST_PAGE_A {
        MANIFEST_PAGE_B
    } else {
        MANIFEST_PAGE_A
    }
}

/// Read the catalog + free-list chain-head pids out of a slot's fixed header
/// WITHOUT a full [`Manifest::decode`]. Header-only on purpose: the OTHER
/// (non-winning) generation's body may reference `SnapshotRoots` / L2P pages the
/// engine has since reclaimed — a full decode would then fail and we'd lose
/// track of that slot's (still-intact) chains, leaking + mis-flagging them. The
/// chains themselves are never freed except on shrink, so they stay walkable
/// regardless of the rest of the body's validity. Returns `(volume_head,
/// snapshot_head, free_list_head)`; `free_list_head` is [`NULL_PAGE`] on a slot
/// written by the file path (no persisted bitmap).
fn slot_catalog_heads(page_store: &PageStore, slot: PageId) -> Option<(PageId, PageId, PageId)> {
    let (_, page) = page_store.settle_manifest_slot(slot).ok()?.ok()?;
    let p = page.payload();
    let body_version =
        u32::from_le_bytes(p[OFF_BODY_VERSION..OFF_BODY_VERSION + 4].try_into().ok()?);
    if !is_supported_body_version(body_version) {
        return None;
    }
    let vol = u64::from_le_bytes(
        p[OFF_VOLUME_CATALOG_HEAD..OFF_VOLUME_CATALOG_HEAD + 8]
            .try_into()
            .ok()?,
    );
    let snap = u64::from_le_bytes(
        p[OFF_SNAPSHOT_CATALOG_HEAD..OFF_SNAPSHOT_CATALOG_HEAD + 8]
            .try_into()
            .ok()?,
    );
    let free_list = u64::from_le_bytes(
        p[OFF_FREE_LIST_HEAD..OFF_FREE_LIST_HEAD + 8]
            .try_into()
            .ok()?,
    );
    Some((vol, snap, free_list))
}

/// Enumerate the catalog chain pids referenced by BOTH manifest slots. Both
/// generations' chains are legitimately live (double-buffer), so the verifier +
/// orphan-reclaim must keep every one of them — walking only the winning slot
/// would flag the other slot's chains as leaked. Header-only head reads (see
/// [`slot_catalog_heads`]) so a slot whose body references reclaimed pages still
/// contributes its catalog chains.
pub(crate) fn catalog_chain_pids_all_slots(page_store: &PageStore) -> Vec<PageId> {
    let mut pids = Vec::new();
    for slot in [MANIFEST_PAGE_A, MANIFEST_PAGE_B] {
        let Some((vol_head, snap_head, free_list_head)) = slot_catalog_heads(page_store, slot)
        else {
            continue;
        };
        for (head, kind) in [
            (vol_head, CatalogKind::Volumes),
            (snap_head, CatalogKind::Snapshots),
        ] {
            if let Ok(p) = catalog::chain_pids(page_store, head, kind) {
                pids.extend(p);
            }
        }
        // The persisted free-list bitmap run (incl. its growth reserve) is a live
        // per-slot anchor too: orphan-reclaim must not free it. NULL_PAGE = file
        // path / not yet persisted → no run.
        if let Ok(p) = catalog::free_list_run_pids(page_store, free_list_head) {
            pids.extend(p);
        }
    }
    pids
}

/// Enumerate only the intentionally unwritten growth-reserve pages belonging
/// to either manifest slot's persisted free-list bitmap run.
pub(crate) fn free_list_reserve_pids_all_slots(page_store: &PageStore) -> Vec<PageId> {
    let mut pids = Vec::new();
    for slot in [MANIFEST_PAGE_A, MANIFEST_PAGE_B] {
        let Some((_vol_head, _snap_head, free_list_head)) = slot_catalog_heads(page_store, slot)
        else {
            continue;
        };
        if let Ok(reserve) = catalog::free_list_reserve_pids(page_store, free_list_head) {
            pids.extend(reserve);
        }
    }
    pids
}

impl ManifestStore {
    /// Load the newest valid manifest slot from disk without mutating the
    /// page store. Returns `Ok(None)` if neither slot carries a decodable
    /// manifest page.
    pub fn load_latest(page_store: &PageStore) -> Result<Option<LoadedManifest>> {
        Ok(Self::load_newest_valid(page_store).ok())
    }

    /// `Err`: why the newest of the slots cannot be used, `None` when there is
    /// no manifest at all.
    fn load_newest_valid(
        page_store: &PageStore,
    ) -> std::result::Result<LoadedManifest, Option<MetaDbError>> {
        let refuses_loss = page_store.refuses_loss();
        let mut candidates = Vec::new();
        let mut lost = None;
        for slot in [MANIFEST_PAGE_A, MANIFEST_PAGE_B] {
            match page_store.settle_manifest_slot(slot) {
                Ok(Ok((sequence, page))) => candidates.push((slot, sequence, page)),
                Ok(Err(claim)) => lost = lost.max(claim),
                Err(err) if refuses_loss => return Err(Some(err)),
                Err(_) => {}
            }
        }
        candidates.sort_unstable_by(|a, b| b.1.cmp(&a.1));
        if let Some((_, sequence, page)) = candidates.first() {
            page_store.begin_seal_epoch(*sequence, Some(page.sealed_since(*sequence)));
        }

        let mut newest_unusable = None;
        for (slot, sequence, page) in candidates {
            match load_slot_body(page_store, slot, sequence, &page) {
                Ok(loaded) => {
                    // A slot is only written over when the other one is safe, and
                    // what the older manifest names is in use for other things by
                    // then: it would be another database than the one that was there.
                    let newer = match newest_unusable {
                        Some(err) => Some(format!("a newer one cannot be read ({err})")),
                        None => lost.filter(|&lost| lost > sequence).map(|_| {
                            "no copy of the other slot is good, which may have a newer one".into()
                        }),
                    };
                    return match newer {
                        Some(newer) if refuses_loss => Err(Some(MetaDbError::Corruption(format!(
                            "manifest {sequence} is the newest that is whole, but {newer}. To \
                             go back to it loses what came later and can mix up data; \
                             Config::accept_metadata_loss does it nevertheless"
                        )))),
                        Some(newer) => {
                            tracing::warn!(slot, sequence, "metadb: opening an older manifest: {newer}");
                            Ok(loaded)
                        }
                        None => Ok(loaded),
                    };
                }
                Err(err) => {
                    tracing::warn!(
                        slot,
                        sequence,
                        error = %err,
                        "metadb manifest slot body failed to decode"
                    );
                    newest_unusable.get_or_insert(err);
                }
            }
        }
        Err(newest_unusable)
    }

    fn new_seeded(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        faults: Arc<FaultController>,
        loaded: &LoadedManifest,
    ) -> Result<Self> {
        let mut store = Self {
            page_store,
            page_cache,
            sequence: loaded.sequence,
            next_slot: other_slot(loaded.slot),
            slot_volume_chain: [Vec::new(), Vec::new()],
            slot_snapshot_chain: [Vec::new(), Vec::new()],
            slot_free_list_run: [Vec::new(), Vec::new()],
            slot_free_list_reserve: [0, 0],
            next_commit_restart_free: Vec::new(),
            faults,
        };
        // Seed BOTH slots' chains so the next commit (to the OTHER slot) reuses
        // that slot's existing pids in place instead of leaking them. The
        // winning slot's heads come from its decoded manifest; the other slot's
        // come from a header-only read (its body may reference reclaimed pages,
        // but its catalog chains are intact — see [`slot_catalog_heads`]).
        store.seed_slot_chains(
            loaded.slot,
            loaded.manifest.volume_catalog_head_pid,
            loaded.manifest.snapshot_catalog_head_pid,
            loaded.manifest.free_list_head,
        );
        let other = other_slot(loaded.slot);
        if let Some((vol_head, snap_head, free_list_head)) =
            slot_catalog_heads(&store.page_store, other)
        {
            store.seed_slot_chains(other, vol_head, snap_head, free_list_head);
        }
        let head = loaded.manifest.free_list_head;
        if head != NULL_PAGE
            && let Ok(bitmap) = catalog::read_free_list_run(&store.page_store, head)
        {
            store.set_published(loaded.manifest.page_high_water, bitmap);
        }
        // What was made the same in all copies has to be so after the next crash.
        if store.page_store.has_copies() {
            store.page_store.sync()?;
        }
        Ok(store)
    }

    /// The pages of the newest manifest, for [`PageStore::check_pages`].
    fn set_published(&self, high_water: u64, free_bitmap: Vec<u8>) {
        let runs = self.slot_free_list_run.iter().zip(self.slot_free_list_reserve);
        let unwritten = runs.flat_map(|(run, reserve)| &run[run.len() - reserve..]);
        self.page_store.set_published(crate::page_store::Published::new(
            high_water,
            free_bitmap,
            unwritten.copied(),
        ));
    }

    /// Open an existing manifest. Unlike [`open_or_create`](Self::open_or_create),
    /// this never writes a fresh empty manifest when both slots are invalid.
    pub fn open_existing(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        faults: Arc<FaultController>,
    ) -> Result<(Self, Manifest)> {
        // A database of another version fails on both slots: say so, rather than
        // that there is no manifest.
        let loaded = Self::load_newest_valid(&page_store).map_err(|unusable| {
            unusable.unwrap_or_else(|| {
                MetaDbError::Corruption("no valid manifest slot found in existing database".into())
            })
        })?;
        let store = Self::new_seeded(page_store, page_cache, faults, &loaded)?;
        Ok((store, loaded.manifest))
    }

    /// Open the manifest for a page store, creating a fresh empty
    /// manifest on disk if neither slot is valid. Returns the loaded
    /// (or freshly-persisted) [`Manifest`] alongside the store.
    pub fn open_or_create(
        page_store: Arc<PageStore>,
        page_cache: Arc<PageCache>,
        faults: Arc<FaultController>,
    ) -> Result<(Self, Manifest)> {
        if let Some(loaded) = Self::load_latest(&page_store)? {
            let store = Self::new_seeded(page_store, page_cache, faults, &loaded)?;
            return Ok((store, loaded.manifest));
        }
        let mut store = Self {
            page_store,
            page_cache,
            sequence: 0,
            next_slot: MANIFEST_PAGE_A,
            slot_volume_chain: [Vec::new(), Vec::new()],
            slot_snapshot_chain: [Vec::new(), Vec::new()],
            slot_free_list_run: [Vec::new(), Vec::new()],
            slot_free_list_reserve: [0, 0],
            next_commit_restart_free: Vec::new(),
            faults,
        };
        let mut empty = Manifest::empty();
        store.commit(&mut empty)?;
        Ok((store, empty))
    }

    /// Record the chain pids a slot references (walked from its head anchors).
    /// Used to seed both slots at open so subsequent commits reuse pids in
    /// place rather than leaking the slot's existing chain.
    fn seed_slot_chains(
        &mut self,
        slot: PageId,
        vol_head: PageId,
        snap_head: PageId,
        free_list_head: PageId,
    ) {
        let idx = slot_index(slot);
        self.slot_volume_chain[idx] =
            catalog::chain_pids(&self.page_store, vol_head, CatalogKind::Volumes)
                .unwrap_or_default();
        self.slot_snapshot_chain[idx] =
            catalog::chain_pids(&self.page_store, snap_head, CatalogKind::Snapshots)
                .unwrap_or_default();
        self.slot_free_list_run[idx] =
            catalog::free_list_run_pids(&self.page_store, free_list_head).unwrap_or_default();
        self.slot_free_list_reserve[idx] =
            catalog::free_list_reserve_pids(&self.page_store, free_list_head)
                .map_or(0, |reserve| reserve.len());
    }

    /// Pids the next [`Self::prepare_commit`]'s manifest does not reference
    /// and no restart needs — superseded by it (freed only once it is durable)
    /// or reserved unused by an allocation pool. Recorded free in its
    /// persisted bitmap so a crash right after the publish leaks none of them.
    pub(crate) fn stage_free_after_restart(&mut self, pids: Vec<PageId>) {
        self.next_commit_restart_free = pids;
    }

    /// Current in-memory sequence number; bumped by each successful
    /// [`commit`](Self::commit).
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Page id that the next commit will target.
    pub fn next_slot(&self) -> PageId {
        self.next_slot
    }

    /// Durably commit `manifest`. Writes, in order:
    ///
    /// 1. the target slot's volume + snapshot catalog chains (reusing their pids
    ///    in place, growing/shrinking continuations), plus — on a fixed-capacity
    ///    device — the persisted free-list bitmap chain (`free_list_head`), then
    ///    fsync;
    /// 2. the manifest slot page (pointing at the chain heads), then fsync.
    ///
    /// Only the target slot's chains + body are touched, so the other slot's
    /// generation stays fully intact — a torn new slot falls back to it. Pages
    /// the chains no longer need (a shrink) are freed only after the slot is
    /// durable.
    ///
    /// On failure before the manifest fsync, in-memory state is untouched (the
    /// retry targets the same slot).
    pub fn commit(&mut self, manifest: &mut Manifest) -> Result<()> {
        let prepared = self.prepare_commit(manifest)?;
        self.publish_prepared(prepared)
    }

    /// Encode and persist every page except the manifest slot itself.
    ///
    /// The target slot is the sacrificial (older) half of the double buffer, so
    /// its catalog/free-list chains may be rewritten before publication while
    /// the other slot remains the crash fallback. Callers may run this phase
    /// outside their global apply barrier once the manifest generation is
    /// frozen.
    pub(crate) fn prepare_commit(
        &mut self,
        manifest: &mut Manifest,
    ) -> Result<PreparedManifestCommit> {
        let new_sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| MetaDbError::Corruption("manifest sequence overflow".into()))?;
        let target_slot = self.next_slot;
        let idx = slot_index(target_slot);
        let generation = manifest.checkpoint_lsn;

        // v27: materialize the parallel all-NULL delta-run heads array for a
        // manifest built by mutating `refcount_shard_roots` directly (create /
        // persist-off / tests). A persist commit assigns real heads with the
        // matching length before commit, so this only fills the "not yet
        // touched" case; a wrong non-NULL length still surfaces via
        // `assert_durable_seq_invariant` inside `check_encodable` below.
        if manifest.refcount_delta_run_heads.len() != manifest.refcount_shard_roots.len()
            && manifest
                .refcount_delta_run_heads
                .iter()
                .all(|&h| h == NULL_PAGE)
        {
            manifest.refcount_delta_run_heads =
                vec![NULL_PAGE; manifest.refcount_shard_roots.len()].into_boxed_slice();
        }

        // Fail fast (region fit + durable_seq invariant) before any allocation.
        manifest.check_encodable()?;

        // 1. Serialise both tables, then lay them over the target slot's chains
        //    (reusing pids in place). The byte encoders run before any
        //    allocate() so a malformed entry leaks nothing.
        let volume_bytes = manifest.encode_volume_catalog_bytes()?;
        let snapshot_bytes = manifest.encode_snapshot_catalog_bytes()?;
        let (vol_chain, vol_sealed, vol_free) = catalog::build_catalog_chain(
            &self.page_store,
            CatalogKind::Volumes,
            &volume_bytes,
            &self.slot_volume_chain[idx],
            generation,
        )?;
        let (snap_chain, snap_sealed, snap_free) = catalog::build_catalog_chain(
            &self.page_store,
            CatalogKind::Snapshots,
            &snapshot_bytes,
            &self.slot_snapshot_chain[idx],
            generation,
        )?;

        // 1b. [device path only] Build the persisted free-list bitmap chain so
        //     the next open loads the free list in O(bitmap pages) instead of a
        //     ~O(meta size) bounded page scan (~75 s → <5 s on a large meta LD).
        //     Its own chain pages are frontier-appended (see
        //     `alloc_free_list_chain`): they MUST NOT perturb the free list they
        //     encode, so this is the LAST allocation of the commit and the
        //     `(high_water, free_list)` pair snapshotted right after is what the
        //     bitmap + `page_high_water` are built from. The file path keeps its
        //     EOF-scan open and never persists a bitmap (`free_list_head` stays
        //     NULL) — zero regression.
        let is_device = self.page_store.capacity_pages().is_some();
        let (fl_run, fl_sealed, fl_free, free_bitmap) = if is_device {
            let existing = self.slot_free_list_run[idx].clone();
            // Pages the bitmap needs to cover [FIRST_DATA_PAGE, high_water); +1
            // slack so the frontier-append below (when relocating) can't push the
            // bitmap past the run it's sized for.
            let needed = catalog::free_list_run_data_pages(catalog::free_list_bitmap_len(
                self.page_store.high_water(),
            )) + 1;
            let (fl_run, fl_free) = if existing.len() >= needed {
                // Reuse the whole run in place (steady state — no allocation, so
                // the free-list snapshot below is untouched).
                (existing, Vec::new())
            } else {
                // Relocate: allocate a fresh CONTIGUOUS run with geometric reserve
                // (bounds lifetime relocation churn to O(N)), free the old run.
                // Frontier-append never pops the interior free list, so the
                // snapshot stays consistent.
                let new_cap = needed.max(existing.len().saturating_mul(2));
                let fresh = self.page_store.allocate_frontier_pages(new_cap)?;
                (fresh, existing)
            };
            // Snapshot of the free list as of this commit, plus every page
            // awaiting reclaim and the pids this manifest supersedes (freed only
            // after it is durable): reusable after any restart, and never
            // referenced by this manifest, so a crash after the publish loses
            // none of them (see `snapshot_persistable_free_bitmap`).
            // A volume made since the last checkpoint may be named here with the roots
            // it was made with.
            let roots = (manifest.volumes.iter().map(|v| &v.l2p_shard_roots))
                .chain(manifest.snapshots.iter().map(|s| &s.l2p_shard_roots));
            self.page_store
                .unpark_each(roots.flat_map(|roots| roots.iter().copied()));
            let mut superseded = std::mem::take(&mut self.next_commit_restart_free);
            superseded.extend(vol_free.iter().chain(&snap_free).chain(&fl_free).copied());
            let (h2, bitmap) = self
                .page_store
                .snapshot_persistable_free_bitmap(&superseded);
            debug_assert_eq!(bitmap.len(), catalog::free_list_bitmap_len(h2));
            let fl_sealed = catalog::seal_free_list_run(
                &fl_run,
                &bitmap,
                generation,
                self.page_store.seal_epoch(),
            )?;
            (fl_run, fl_sealed, fl_free, (h2, bitmap))
        } else {
            (Vec::new(), Vec::new(), Vec::new(), (0, Vec::new()))
        };

        // 2. Chain pages durable BEFORE the manifest slot references them (same
        //    "external pages first" discipline as L2P / RC / deadlist).
        let mut sealed = vol_sealed;
        sealed.extend(snap_sealed);
        sealed.extend(fl_sealed);
        self.page_store.write_sealed_page_runs(sealed)?;
        self.page_store.sync()?;

        // 3. Manifest slot, pointing at the chain heads.
        manifest.volume_catalog_head_pid = vol_chain[0];
        manifest.snapshot_catalog_head_pid = snap_chain[0];
        if is_device {
            // Authoritative pair from the post-allocation snapshot above; the
            // bitmap covers `[FIRST_DATA_PAGE, page_high_water)`.
            manifest.free_list_head = fl_run[0];
            manifest.page_high_water = free_bitmap.0;
        } else {
            // v24: sample the page high-water AFTER every allocation this commit
            // made (checkpoint roots + the catalog chains just built above), so
            // it is a strict upper bound on every page id these roots reach. The
            // file open scans to EOF and doesn't depend on it.
            manifest.page_high_water = self.page_store.high_water();
        }
        let mut page = Page::new(PageHeader::new(PageType::Manifest, new_sequence));
        manifest.encode(&mut page, vol_chain[0], snap_chain[0])?;
        page.set_birth_lsn(self.page_store.seals().since);
        page.seal_at(target_slot, new_sequence);

        Ok(PreparedManifestCommit {
            new_sequence,
            target_slot,
            generation,
            manifest_page: page,
            volume_chain: vol_chain,
            snapshot_chain: snap_chain,
            free_list_run: fl_run,
            volume_free: vol_free,
            snapshot_free: snap_free,
            free_list_free: fl_free,
            free_bitmap,
            is_device,
        })
    }

    /// Publish a prepared generation by writing only its manifest slot page.
    pub(crate) fn publish_prepared(&mut self, prepared: PreparedManifestCommit) -> Result<()> {
        let cleanup = self.publish_prepared_deferred_cleanup(prepared)?;
        self.cleanup_published(cleanup);
        Ok(())
    }

    /// Publish without enqueueing obsolete catalog pages for reclaim. The
    /// checkpoint path uses this form so only the 4 KiB slot write, sync, and
    /// in-memory generation flip run under its apply gate.
    pub(crate) fn publish_prepared_deferred_cleanup(
        &mut self,
        prepared: PreparedManifestCommit,
    ) -> Result<PublishedManifestCleanup> {
        let PreparedManifestCommit {
            new_sequence,
            target_slot,
            generation,
            manifest_page,
            volume_chain,
            snapshot_chain,
            free_list_run,
            volume_free,
            snapshot_free,
            free_list_free,
            free_bitmap,
            is_device,
        } = prepared;
        let idx = slot_index(target_slot);

        debug_assert_eq!(self.next_slot, target_slot);
        debug_assert_eq!(self.sequence.saturating_add(1), new_sequence);
        self.page_store.write_page(target_slot, &manifest_page)?;
        self.faults.inject(FaultPoint::ManifestFsyncBefore)?;
        self.page_store.sync()?;
        self.faults.inject(FaultPoint::ManifestFsyncAfter)?;

        // 4. Durable — point of no return. Advance bookkeeping. What this manifest
        //    does not name can be written over from here on, with a new epoch.
        self.page_store.begin_seal_epoch(new_sequence, None);
        self.sequence = new_sequence;
        self.next_slot = other_slot(target_slot);
        self.slot_volume_chain[idx] = volume_chain;
        self.slot_snapshot_chain[idx] = snapshot_chain;
        if is_device {
            let (high_water, bitmap) = free_bitmap;
            self.slot_free_list_reserve[idx] =
                free_list_run.len() - catalog::free_list_run_data_pages(bitmap.len());
            self.slot_free_list_run[idx] = free_list_run;
            self.set_published(high_water, bitmap);
        }

        let mut pages = volume_free;
        pages.extend(snapshot_free);
        pages.extend(free_list_free);
        Ok(PublishedManifestCleanup { generation, pages })
    }

    /// Enqueue post-publish catalog garbage in one deferred-free batch. Errors
    /// are space leaks only: the new manifest slot is already durable and open
    /// recovery can reclaim the orphaned pages.
    pub(crate) fn cleanup_published(&self, cleanup: PublishedManifestCleanup) {
        for &pid in &cleanup.pages {
            self.page_cache.invalidate(pid);
        }
        if let Err(err) = self
            .page_store
            .free_many(&cleanup.pages, cleanup.generation)
        {
            tracing::warn!(
                pages = cleanup.pages.len(),
                error = %err,
                "metadb: failed to free shrunken manifest catalog chain pages"
            );
        }
    }
}

fn load_slot_body(
    page_store: &PageStore,
    slot: PageId,
    sequence: u64,
    page: &Page,
) -> Result<LoadedManifest> {
    Ok(LoadedManifest {
        slot,
        sequence,
        manifest: Manifest::decode(page, page_store)?,
    })
}
