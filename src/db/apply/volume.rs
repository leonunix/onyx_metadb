use super::*;

/// Allocate a fresh shard group for a `CreateVolume` apply. Delegates
/// to [`create_l2p_shards`]; kept separate so the Db public API and
/// the recovery replay closure share one call site.
pub(in crate::db) fn apply_create_volume(
    page_store: &Arc<PageStore>,
    page_cache: &Arc<PageCache>,
    shard_count: u32,
    metrics: Arc<MetaMetrics>,
    use_buffer: bool,
    created_lsn: Lsn,
) -> Result<(Vec<L2pShard>, Box<[PageId]>)> {
    let n = validate_shard_count(shard_count)?;
    create_l2p_shards(
        page_store.clone(),
        page_cache.clone(),
        n,
        metrics,
        use_buffer,
        created_lsn,
    )
}

/// Build the new volume's shard group for a clone. Each source root
/// becomes the initial root of a fresh [`PagedL2p`]; empty source
/// shards (`NULL_PAGE` root) get a freshly-allocated empty leaf so the
/// tree is always operable.
pub(in crate::db) fn build_clone_volume_shards(
    src_shard_roots: &[PageId],
    page_store: &Arc<PageStore>,
    page_cache: &Arc<PageCache>,
    created_lsn: Lsn,
    metrics: Arc<MetaMetrics>,
    use_buffer: bool,
) -> Result<(Vec<L2pShard>, Box<[PageId]>)> {
    let mut shards = Vec::with_capacity(src_shard_roots.len());
    let mut actual_roots = Vec::with_capacity(src_shard_roots.len());
    for (shard_idx, &root) in src_shard_roots.iter().enumerate() {
        let tree = if root == crate::types::NULL_PAGE {
            PagedL2p::create_with_cache(page_store.clone(), page_cache.clone(), created_lsn)?
        } else {
            PagedL2p::open_with_cache(
                page_store.clone(),
                page_cache.clone(),
                root,
                created_lsn + 1,
            )?
        };
        actual_roots.push(tree.root());
        shards.push(super::helpers::make_l2p_shard(
            tree,
            page_cache,
            shard_idx,
            metrics.clone(),
            // Cloned volume has no on-disk dirty pages of its own
            // yet; its shards' content is durable for every LSN at
            // or before `created_lsn` (because the volume didn't
            // exist before). Setting `last_flushed_lsn = created_lsn`
            // keeps `Db::compute_min_last_flushed_lsn` from being
            // dragged down to 0 by a fresh volume that hasn't been
            // flushed yet. Subsequent partial flushes bump it as
            // usual.
            created_lsn,
            use_buffer,
        ));
    }
    Ok((shards, actual_roots.into_boxed_slice()))
}
