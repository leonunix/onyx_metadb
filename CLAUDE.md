# onyx-metadb

Onyx 的定制元数据引擎（crate）。独立 git 仓库，但通过 path dep 被 onyx-storage 主
crate 引用——onyx **唯一**的 meta backend。所有针对 onyx 写路径需求做的 API 形状让步
（fused WalOp、`atomic_batch_*`、L2pValue 头 8B 即 PBA 的契约、snapshot-aware refcount
规则等）保留为长期不变量；不再为"抽象通用 KV"留中立接口。

## 构建与测试

```bash
cargo build
cargo test
cargo build --release
cargo test -- --ignored  # 长跑 proptest + 故障注入，发布前必跑 ，测试需要限定1个线程。不然会相互锁死
```

测试覆盖率目标 90%+。`--ignored` 的用例不是可选，是发布门控。仓库当前 `#[test]` 标
记 ~570 个（src/ + tests/，proptest 共享 harness）。

## 模块地图

| 模块 | 路径 | 职责 |
|------|------|------|
| db | `src/db.rs` + `src/db/*.rs` | `Db` facade：shard 路由、apply gate、commit_ops、L2P / refcount / dedup / snapshot / volume lifecycle 入口 |
| tx | `src/tx.rs` | `Transaction`：累积 `WalOp`，一次 `commit()` = 一条 WAL 记录、一次 group fsync |
| wal | `src/wal/` | Append-only segment 文件 + group commit writer + recovery |
| page_store | `src/page_store.rs` | 4 KiB page 分配/释放/读/写（Linux O_DIRECT），free list 打开时从 bitmap 读回（device）或重建（file），writeback worker（in-flight pid 保护） |
| manifest | `src/manifest.rs` + `src/manifest/` | 双缓冲 manifest：volume entries（含 ordinal + drop pending）、shard roots、dedup level heads / shard heads、checkpoint_lsn、WAL tail |
| paged | `src/paged/` | Paged COW radix tree（用于 L2P）；按列编码的 leaf（`leaf.rs`，一页管 128~512 个 LBA）、read view、index pin |
| places | `src/places.rs` | "一页管多少格"可变的表：页怎么拆、怎么并。L2P leaf 和 refcount 页共用 |
| shard_keys | `src/shard_keys.rs` | 一个 key 归哪个 shard、在 shard 里排第几（连续编号，没有空洞） |
| paged_meta | `src/paged_meta.rs` | 旧的串联 meta 页，只剩 cuckoo 的老格式和 paged_reverse 在用 |
| paged_reverse | `src/paged_reverse/` | legacy dedup_reverse 的 paged-array + overflow 链；当前 onyx 主路径已退役持久 reverse，保留给旧实验/测试直至清理 |
| refcount | `src/refcount/` | PBA refcount：per-shard paged array + DeltaMap，apply lane 在 commit 边界排干 delta。`page.rs` = 页格式（每 64 个计数取够用的位数），`group.rs` = 折叠时重写一组，`array.rs` = 页表 + 发布/回退 |
| dedup | `src/dedup/` | dedup_index：4 tier（L0 cuckoo filter → L1 hot cache → page cache → on-disk cuckoo）+ apply lanes；`cuckoo.rs` / `index.rs` / `l1_cache.rs` / `sketch.rs`（L0 是 16-bit cuckoo filter，按完整的 64 位哈希算（`filter_item`），饱和后 lossless 降级；`fp_of` 的 32 位只给 L1 用） |
| dedup_types | `src/dedup_types.rs` | `Hash8`（xxh3_64，8 字节）/ `DedupValue`（27 字节，cuckoo 槽位 32 字节零 padding）/ 大小常量。短哈希 schema：pair 碰撞率 ~1.5e-8，需要 client（onyx）做字节验证；旧的 32-byte SHA-256 布局已退役 |
| apply_gate | `src/apply_gate.rs` | commit apply 与 flush / snapshot 之间的 RwLock；commit 持 read，flush / snapshot / drop 持 write |
| epoch | `src/epoch.rs` | per-shard epoch 槽位（NVMe worker 容量已扩） |
| affinity | `src/affinity.rs` | apply lane / WAL writer 的 CPU pinning |
| cache | `src/cache.rs` | 16 内部 shard page cache（LRU，scan-resistant，invalidate-on-modify dirty pin，`get_bypass` 给 cuckoo / refcount array 的批量 scan 用；legacy paged_reverse 如被触碰也用 bypass） |
| metrics | `src/metrics.rs` | 运行时计数器/延迟累计；`metadb_metrics_summary.py` 解析这个 |
| recovery | `src/recovery.rs` | 打开时 WAL replay；apply 必须幂等（refcount delta + paged COW + cuckoo put；legacy dedup_reverse op 若存在也必须幂等） |
| verify | `src/verify.rs` | 结构校验 + offline audit（`metadb-verify` 入口） |
| testing | `src/testing/` | `FaultController` / `FaultPoint`，proptest 共享 harness |
| bin | `src/bin/` | CLI：verify / soak / bench / dump / replay |
| scripts | `scripts/` | 本地诊断脚本（`metadb_metrics_summary.py` 等） |

> 历史：`src/lsm/` 和 `src/btree/` 已 retire（commit `0e1c69e`），不要再
> 引用。dedup_index / refcount 都走专用 paged/cuckoo 系列；dedup_reverse 是已退役的 legacy 路径。
> L2P 之外**没有 LSM、没有 B+tree**。看到任何 PR 想"引一个 LSM 来做 X"先停下
> 来读 `docs/DESIGN.md` 里的 workload 拆分理由。

## 关键不变式（非显而易见的，动之前先读）

### 锁序

- commit path（`Db::commit_ops`）不再有全局 commit_lock。`wal.submit` 在无锁下
  并发，WAL writer 负责 group commit；submit 返回拿到 LSN 后，通过
  `last_applied_lsn` + `commit_cvar` 排队等 "我的 LSN - 1 已经 apply 完"，然后持
  `apply_gate.read()` apply ops、bump `last_applied_lsn`、notify_all，**最后**才
  drop read guard。LSN 顺序 ≡ apply 顺序依旧成立，但序列化的是 apply 阶段而不是
  WAL fsync，所以 batch 重新形成。`flush` / `take_snapshot` / `drop_snapshot` 取
  `apply_gate.write()` 排干所有 apply，保证采样的 `last_applied_lsn` 和 tree 状态
  对齐。**bump 必须在 drop read gate 之前**，否则 flush 可能采到"tree 含 op N + 
  checkpoint_lsn = N-1"的组合，recovery double-apply（refcount incref 非幂等）。
- **TRIM（`Discard`）和删快照（`ReleaseSnapshot`）不停提交**（`db/commit/range_op.rs`）：只持读门，和 commit 一样
  按 footprint 排进 L2P / refcount lane，各 shard 在自己的 lane 上算出要释放的映射。快照的 `released_below`
  在 `complete_retained_dispatch` **之前**写进 `snap_info_cache`，之后的 commit 才不会漏减引用；写 manifest 要先放掉
  `apply_gate`（sync cycle 持 `manifest_state` 等读者），但在放 BFG guard 之前。树模式仍走 `lifecycle_step`（写门）。
  **只有自己放掉的映射太多时才强制检查点**（`Db::gave_up`，同一个 BFG 里超过 `MAX_UNPUBLISHED` = 100 万条）。以前看的是
  整个卷的 L2P 缓冲，忙的卷上每次 TRIM 都触发一次完整检查点，日志空间要晚几秒才放（2026-12-27 修）。
- **带快照的卷也走 lane**：`apply_l2p_bucket_buffer` 用 `shard_snapshot_pins` 判断快照是否还持有新旧映射；只有树模式、
  非权威 refcount 和 replay 才退回串行。
- **dedup_index 写路径 = BFG 分槽 staging + checkpoint 排空**（`dedup/staging.rs`、
  `dedup/index.rs`）：apply 只把 mutation 合进本 commit BFG 的 staging 槽（读路径先查
  staging），sync cycle 只排空本 BFG 的槽，在私有页副本上跑 COW txn（`CuckooTxn`），新页 +
  新 page map 随本轮 manifest 发布后才 install。所有 cuckoo 写者（checkpoint、resize walker、
  begin/finish）串行在 `DedupIndex::ckpt_lock` 上，**锁序 ckpt_lock → apply_gate**。
  page-shard 锁只用来让 reader 和 install 的 `page_table` 换页互斥。
- 去重表扩容中（两张表）重启：`for_each_parallel` 先把 NEW 的哈希收进内存再走 OLD（不能逐条去 NEW 查，2.2 亿条要 6 分钟），
  顺便记下 OLD 开头有多少页已经搬完（`copied_pages`），walker 从那里接着搬。搬一遍要几小时，每次从头来的话经常重启的机器永远搬不完。
- **refcount 的 shard 锁**（`refcount/shard.rs`；legacy `paged_reverse/` 遵守同样规则）：每
  shard 一组锁（delta lock + array lock）。apply lane worker 持 delta lock 简短地 merge
  ops、再持 array lock flush；read 路径只读 delta，miss 落 array。**改 lock 顺序 = 死
  锁风险**，新增跨 shard 聚合接口（multi_get / scan）必须按 shard index 顺序拿。
- L2P / refcount / dedup shard 的并发都建立在"shard 是 mutation 单位"上。跨 shard 操
  作（`take_snapshot`、`diff_with_current`、`drop_volume`）必须按 shard index 顺序取
  锁，避免和写路径死锁。新增聚合接口（比如 `multi_get_*` 按 shard bucket）也要遵守这条。

### 分片

- L2P 和 refcount 都用 `ShardKeys`（`src/shard_keys.rs`）分片：连续的一组 key（L2P 512 个 LBA、refcount 16384 个块）
  归同一个 shard，每 `shards` 组里每个 shard 恰好一组（次序打散），所以 shard 内部的编号是连续的，没有空洞，索引页和
  页表都是满的。以前按哈希分，索引页平均只用了 15/256。分片数写死在 `Config::shards_per_partition`（默认 16）。
- **一页管多大范围是可变的**（2026-12-27 起，`src/places.rs`）：L2P leaf 128/256/512 个 LBA，refcount 页
  512~16384 个块，放不下就对半拆，要整体重写时才并回去。**页在用期间管的范围不变**（读旧版本的人靠这个），拆/并一律
  写新 pid。refcount 页里 2~3 位一个计数（实测），以前是 12 字节。
- **格式不迁移**：manifest 的 `OFF_LEAF_FORMAT`（= `paged::leaf::VERSION`）和每个 refcount shard 根页里的
  版本 + shard 号对不上就拒绝打开，要重建 pool。改编码或分组方式必须升对应的版本号。
- leaf 放不下的映射（单元超过 255 块、压缩后 ≥ 1 MiB 等，见 `leaf::Mapping::parse`）在 **commit 入口**就拒绝
  （`check_values`）：到检查点才发现会把整个库停掉。onyx 那边 `OnyxConfig::validate` 限制单元大小。
- dedup: `Config::dedup_shards`（默认 8）。**当前最优值**——见
  [memory: phase4_dedup_shards_results](dev:phase4)。`MAX_DEDUP_SHARDS = 64`。N=4
  是不稳定平衡点，不要默认。manifest v8 持久化 `dedup_shards` + per-shard heads。
- **改 shard 数或哈希函数 = 数据迁移**，不要当普通 refactor 处理。

### Page cache

- 一个 `Db` 只持有一个 `Arc<PageCache>`，clone 给所有 L2P shard / refcount shard /
  dedup_index；legacy paged_reverse 若被启用也共享这份 cache。预算在 `cfg.page_cache_bytes`。
- 16 内部 shard，对齐 L2P shard fanout。
- "dirty pin" 是 **invalidate-on-modify + re-insert-on-flush**（不是 refcount pin）。
  脏页不会被驱逐——因为它根本不在 cache 里。维护这条语义的是写路径和 flush 路径，
  别在读路径上加绕过。
- 保持 **`get_bypass`** 给 cuckoo / refcount array（以及 legacy paged_reverse）的批量 scan 用，避免
  热页被全表扫刷掉。
- 当前只 pin L2P **index pages**（`cfg.index_pin_bytes`），leaf 仍走普通 LRU。不要把
  leaf-pin 当作既定优化路线：除非 metrics 显示 leaf miss / leaf read latency 已经成为
  主瓶颈，否则 leaf-pin 的生命周期复杂度通常大于收益。
- dedup_index 多了一个 `cfg.dedup_l1_cache_entries` 控制 L1 hot LRU；`cfg.dedup_cuckoo_buckets`
  按 unique-4K 工作集 sizing（每 bucket 4 slot，目标 load factor 0.5–0.7）。存到 85 % 就不再收新条目
  （`DedupIndex::has_room`）：再满下去每次插入都要连环挪页，检查点从 8 s 变成 46 s，放不下的条目还会让它指向的块永远
  收不回来。条目数盘上不存，**打开时重建 L0 过滤器顺便数出来**；2026-12-27 之前重启后从 0 数起，这个限制等于没有。**桶数偏小
  会触发 `MAX_CUCKOO_CHAIN`**，writer 进 packed-slot retry，污染读 p99。

### WAL / recovery

- WAL 记录体 = `encode_body(&[WalOp])`，CRC32C 覆盖 body。
- recovery = 找到最新有效 manifest → 从 `checkpoint_lsn + 1` 回放 WAL → 截断撕裂的
  尾部。apply 必须**幂等**（apply_op 对同一 op 重放结果一致）。
- WAL 有 `group_commit_max_batch_bytes` / 超时合批，Phase 8b 把 commit path
  的全局锁去掉后真正形成 batch：多 writer 场景下 fsync 数接近 `ceil(ops / batch)`，
  不再是 1:1。单线程提交仍是 1 fsync/op，因为 writer 端没有并发 submit 可合。
- **drop_snapshot / drop_volume 不写日志**：一次 drop = 一次 sync cycle 的 manifest 发布，
  heir 的合并 dead list 和要释放的页（parked，已计入同一个 manifest 的 free bitmap）一起生效，
  没有大小上限，replay 无事可做。规划只持 `lifecycle_op_lock`，发布段持 `drop_gate.write()`，
  见 `src/db/drop.rs` 模块文档。
- **扫描"L2P 还引用哪些块"要把删到一半的快照已经放掉的部分去掉**（`read_view.rs::leaf_parents(from)`，精确到 leaf 里的
  位置）。只按索引页的粒度跳过会多算：一页索引现在管 52 万个 LBA，多算的块要到下次重启才收得回来。
- **日志记录由 `for_each_chunk` / `lifecycle_step`（`src/db/chunked.rs`）限长**：先 append 后 reserve
  LSN；一条记录的效果必须全部 stage 进调用方所在的 BFG。

### Manifest swap

- 任何要替换 root 集合的结构都遵循 **写新页链 → manifest commit → 释放旧页链** 三步：
  L2P shard roots、refcount shard array roots、dedup_index per-shard cuckoo / level heads
  （以及 legacy paged_reverse heads，如果重新启用）。三步之间断电恢复出来的状态要么是 pre-commit、要么是
  post-commit，不能是中间态。fault injection 覆盖这些切换。
- **没有任何 manifest 可达页被原地改写**（WAL-free 下这是崩溃一致性的唯一来源）：L2P 树、
  refcount 数据页 + 页表、v27 segment dir、cuckoo 数据页 + 页表全部 COW 到新 pid，根随
  manifest 发布，旧 pid 发布后才释放。refcount / cuckoo 的 `page_idx -> pid` 表是
  `page_map.rs` 的 COW 基数树（root → node → data），每次只重写改动路径。
  崩溃矩阵测试：`tests/crash_consistency_matrix.rs`（每个 sync-cycle 故障点 × 重开后
  `Db::audit_refcounts` 必须干净）。
- **持久 free-list bitmap（device 后端）= free ∪ deferred_free ∪ 本次 commit 不再引用、发布后才
  释放的页**（`PageStore::snapshot_persistable_free_bitmap` + `ManifestStore::stage_free_after_restart`）：
  checkpoint 收集 L2P retired 快照、rc `pending_superseded`、dedup `checkpoint_superseded`、segment
  页；cold-path commit（open 恢复 / condense-on-open、restore）在 commit 前调
  `helpers::stage_cold_commit_restart_free`。**新增"commit 之后才 free"的路径必须同样登记**，否则每次
  崩溃（或离线工具 open 完就退出）都会永久漏页——bitmap 读入后没有任何东西会再找回它们
  （`metadb-rebuild-free-list` = `Config::device_free_list_scan_on_open` + `reclaim_orphans_on_open` 是唯一的
  离线回收）。
- **还没有哪个 manifest 提到的页一律 parked**（2027-01-01 起，`PageBuf::name_pages`、`allocate_parked_*`）：树手里的预留、
  sample 之后取的批次、运行中新建的卷（根页也算，`create_unnamed`）、condense 新写的段。parked 的页在每个 manifest 的
  bitmap 里都算空闲，所以谁在什么时候写 manifest、崩溃在哪一刻都不漏页。checkpoint 提到它们之前 unpark；不是 checkpoint 写的
  manifest（dedup 扩表、lineage GC）可能先提到新卷的根页，由 `ManifestStore::prepare_commit` unpark。两个方向代价不同：
  多 park 一会儿什么事都没有，少 park 只是漏页，**该 unpark 的没 unpark 会在崩溃后把在用的页分给别人**。
  改这里要跑 `db::tests::snapshot_refcounts` 里名字带 `no_pages` / `between_checkpoints` 的（随机的两个多跑几十遍）。
  clone 的页日志 condense 不自己写 manifest，只改内存里的，由下一个 checkpoint 一起发布。
- **一页从 `deferred_free` 到 free list 必须一步完成**（两把锁一起拿，先 `deferred_free` 后 `inner`；2027-01-01 长程验收发现，
  有延迟释放以来就有的错）：进了 free list 马上会有人拿去用。这时它还在 `deferred_free` 里的话，新的 manifest 会把在用的页记成空闲
  （之后崩溃，这页会分给别人），再释放一次会被当成重复释放、停掉所有写入。测试是 `a_page_taken_again_waits_for_no_reclaim`。
- device 后端的页释放时**不写盘**（`PageDevice::needs_free_stamps`）：盘上看不出一页是不是空闲，只有
  bitmap 知道；file 后端仍写 Free 戳。
- **一起写的页要一起分配**（`PageStore::allocate_batch`）：`FreePages` 先给整段 64 页都空闲的字，再给空闲页最多的字，
  整字用完后 device 宁可先往高水位以上取（`prefers_new_space`，最多到"空闲页占一半"）。逐页 `allocate()` 会让一次
  checkpoint 变成几十万个散落的 4 KiB 写，镜像和 RAID6 都吃不消（2026-12-25：27.7 万个请求/s 降到 1.6 万）。
  相邻的字又要**隔得远**（`next_word` 每次跳设备长度的 0.618）：镜像 LD 上相邻的地址都在同两块盘里，按顺序拿会让整个
  checkpoint 压在两块盘上，写日志在那里排队（固定负载写 p99 0.5 → 2.2 ms）。找字必须按组找（`groups`）：空闲的字成片
  分布，逐字找一次要扫几百万个，而且占着分配锁（大卷上写停过 60 s）。
- **checkpoint 的 IO 阶段里不要留逐 shard 的串行计算**：封页（clone + CRC）和 rc page map 都在 `ckpt_pool` 上并行
  （`set_parallel_seal_enabled`，默认开）。串行时它们占这一阶段的一半，而 checkpoint 不完，LV2 环就不放空间。
- **open 的 lifecycle replay**（崩溃后重放 checkpoint 之后的 Discard / drop / clone 记录）：合成 LSN 从
  `max(checkpoint_lsn, max durable_seq) + 1` 起编（buffer 模式下 `checkpoint_lsn` = min durable_seq 常为 0，
  从它起编会让 replay 的 COW 页 birth 低于 snapshot、rc delta 被 replay-skip 吞掉、clone 的 B 偏低）；replay
  产生的页死亡和 clone livelist 事件在 recovery commit 前 seal（`seal_page_dead_list_accumulator` /
  `seal_page_live_list`）。重放第一条之前先 `show_loaded_segments`：+1 还在 segment 里的块否则读成 0，它的 −1 会被丢掉，
  引用计数一直偏高、空间收不回来。soak 的 fault 模式是唯一能走到这里的测试（中途崩溃）。
- **publish 失败 = 可能已发布**：manifest slot 页写出之后（fsync 前/中/后）出错，重启可能读到这一代。
  错误路径**不得释放**它引用的任何页（dedup guard `publishing()`、dead/live-list 段、L2P 保护），只恢复
  内存记录并 poison。只有 slot 写之前的错误才能按"未发布"回滚。
- **condense 是 COW 的**（一次可重写整张 rc 表）：`flush` 按 device 余量准入 condense
  （`(capacity − high_water + free − capacity/32) / 2`，按 `condense_page_estimate` 计价），超出的 shard 改
  append segment，计数 `flush_rc_condense_deferred_headroom`。

### 多副本设备（`src/copies.rs`、`src/page_store/copies.rs`，2026-12-28 起）

- 设备是镜像时，一份坏了读到哪份不一定。**凡是有校验的读都不能只看一份就下结论**：页走 `PageStore::read_page(s)`（自动换另一份并
  改好），恢复 / 审计工具走 `read_page_of_any_copy`，不要直接用 `read_page_unchecked` 判断"坏了 / 空的 / 没写过"。
- **写页一律 `Page::seal_at(pid, page_store.seal_epoch())`，pid 定了才能封**：`flags` 里存"属于哪个位置"和"第几个 manifest
  之前写的"。前者认出写错地方的页（251 个里漏 1 个），后者在两份都完整但不同时选出新的。`generation` 不能用来比新旧：
  L2P 页是 0，有的可以重复。debug 编译会检查位置。
- 换过来的那份要 sync 才算数（`check_pages` 会做），不然崩溃后坏的回来，再坏另一份就都没了。
- 打开时最新的 manifest 或日志中间的记录**所有副本都坏**：拒绝打开，不退回旧的（旧 manifest 指的页可能已经给了别人）。
  `Config::accept_metadata_loss` 才会退。只有一份的设备（文件）分不清坏和没写完，还是照旧退回。
- 断电时如果盘把 manifest 那 4 KiB 只写了一半、而且两份都这样，也会拒绝打开（分不清是没写完还是写完又坏了）；这时用
  `accept_metadata_loss` 退回去是安全的。现在的盘写缓存不怕断电，不太可能发生。
- 日志环绕过一圈、已经空了的时候，头后面全是上一圈的旧记录；旧记录中间断了也一样是空的（`RingJournal::open` 按 `durable_seq` 判断）。
  头上那块两份拷贝都完整但序号不同时，取**能往下接得最远**的那个（`first_record`）：序号大的可能是盘写串了位置的，取它会悄悄丢掉后面的记录。
- 日志记录的 crc 只管内容；序号和"该在哪一块"由跟在内容后面的 `header_check` 管（旧记录那里没有位置，或者是 0）。没有位置的话，一条还没写完、
  又被盘写错地方的记录看起来像"确认过但丢了"，引擎会拒绝打开（2026-12-28 长程验收发现）。
- 平时没人读的页由 `Db::check_meta_pages`（onyx 的巡检调它）一轮轮读：两份都看，坏的那份改好。`is_page_in_use` 判断一页是不是还有人用，
  空闲页里的旧内容不算坏。
- 改这里跑 `db::tests::copies`（`CRASH_SEED=n CRASH_SEEDS=30`，几十个进程并行）和 `lifecycle_log::ring::tests::two_copies`。

### 离线审计（`src/verify.rs`、`src/verify/walk.rs`）

- 三遍扫描（L2P 树、dedup 页、剩下的页）各用 64 个线程，按批读；free list 里已经有的页不再读。大池子从几小时降到几分钟。
- `orphans` = 没人引用、free list 里也没有的页。不影响数据，但永远收不回来；正常应该是 0。
- `Db::audit_refcounts` 认识 snapshot 和 clone：按"snapshot 范围"里那条计数规则对账。

### Snapshot 范围

- **只有 L2P 支持 snapshot**。Refcount 是累计量、dedup 是 global，都不做 point-in-time。
  看到 "shard_roots.is_empty()" 类的 `debug_assert` 就是在挡这条。
- **`rc_authoritative_reclaim` 下的计数规则**：`rc(pba)` = 指向它的不同
  `(volume, lba, value)` 个数（卷当前映射 ∪ 该卷各 snapshot，同一映射只算一次）+ dedup_index 条目数。
  clone 继承来的映射（与源 snapshot 在该 LBA 的 value 相同）算在源 snapshot 头上，clone 不重复计。
  **比较两条映射一律用 `L2pValue::is_same_mapping`，不能用 `==`**：leaf 里 seq 相差超过 2^32 时旧的会被抬高
  （9 万写/秒约 13 小时就到），卷和 snapshot 里的同一条映射 seq 就不一样了，用 `==` 会把还在用的块放掉（2026-12-27 修）。
  源 snapshot 按 id 认（`VolumeEntry::source_snapshot`），不能用 `created_lsn`：中间没有 commit 的两个 snapshot 这个值相同。
  **谁还拿着旧页，也按这条算**（`clone_cow_pinners_from`，2026-12-28 修）：源 snapshot 还在的 clone 不算，那个
  snapshot 自己就拿着它们共享的页；只有源 snapshot 已经不在的 clone 才算。以前系统里每个 clone 都算，两个互不相干的卷都有 clone
  时，被覆盖的旧页没人放也没人记，永远丢掉（只丢空间，不丢数据）。`verify.rs::clone_birth_shadow_findings` 用同一条规则，两处要一起改。
  一页被几棵树共用时只读一次，但每棵树要的层级都要核对（被提前释放又另作他用的页，只对其中一棵是对的）。
  丢页的测试是 `snapshot_refcounts.rs` 里 `a_crash_loses_no_pages*`、`unrelated_clones_keep_no_pages`。
  因此覆盖 / 删除时必须先问 `any_snap_pins`（自己的 snapshot + clone 的源 snapshot，`SnapInfo::of_volume`）；
  有 pin 的卷整批走 serial apply（`batch_requires_serial_apply`），lane 路径不做这个判断。
- **`drop_snapshot` 先还 rc 再删页**（`src/db/snapshot_release.rs`）：按 `CHUNK_LBAS` 分段，每段一条只带范围的
  `ReleaseSnapshot` 记录，replay 时重新计算；`SnapshotEntry::released_below` 以下该 snapshot 不再 pin 任何块。
  中途失败 / 崩溃留下的 snapshot 只能再删一次（`readable_snapshot` 拒绝其余操作），会从断点继续。
  还有 clone 依赖时拒绝删除。改这条规则必须跑 `src/db/tests/snapshot_refcounts.rs`（随机操作 + 崩溃，逐步对账）。
- **snapshot 的 `capture_watermark` 来自 tree 的 `next_generation`**，所以 open 时它必须高于
  `max_durable_seq()`，不是 `checkpoint_lsn`（所有 shard 的最小值，一个闲 shard 就把它拖得很低）；
  偏低会让重启后新建 snapshot 的页在下一次覆盖写时被释放。
- Snapshot 读走 `SnapshotView`，持 `snapshot_views.read()` 共享 guard；`drop_snapshot`
  发布之后、释放页之前拿一次写侧，等还在读的 view 退出。
- 一棵树要死时该释放哪些页，由 `src/db/exclusive.rs` 按位置对比 index 页得出（不读 leaf、不碰
  无关卷）；依赖"页在树里从不换位置"。能跨卷共享页的只有带 `VOLUME_FLAG_CLONE_LINEAGE` /
  `VOLUME_FLAG_CLONE_SOURCE` 的卷。

### 正常运行时不能用 `force_compact_l2p_buffers`

- 它清空**所有卷**的写缓冲，而且先清空、后更新读视图，只给不会有提交进来的场合用（打开时重放之后、没有后台线程的模式）。
  恢复快照以前也调它（2026-12-28 去掉）：别的卷正在写的话，会短暂读到旧映射，提交时也拿旧映射当"上一个"，引用计数从此就错了，
  还在用的块会被当成没人用。测试是 `a_restore_leaves_the_other_volumes_alone`。
- 要让一个卷的内容都进树，`flush_with_gate(Forced)` 就够了。

### epoch 槽位（`src/epoch.rs`）

- 每个进过 epoch 的线程占一个槽位，**线程结束时还回来**（2026-12-28 起），不够就加一批（1024 个一批）。以前不还，总数 1024：每个卷的块设备有
  64 个以上的线程，建删十几个卷之后提交线程就 panic，只能重启。

### 建库时没用上的预留页

- `create_core` 给新树预留的页，用不完的要在第一次提交之前登记成空闲（`stage_free_after_restart`），不然每个 pool 一建好就丢约 500 页。

## Soak 门控（持续生效，不只是 Phase 8a）

Phase 7（onyx 接入）已 landed，但 standalone soak 仍是任何深层改动的发布门控。`metadb-soak`
二进制不经过 onyx，目标：billions of ops + 进程重启 + fault injection + `metadb-verify`
无报错 + reference-model 无偏差。

所以：

- 任何改 commit path / apply gate / page cache / snapshot / cuckoo /
  refcount delta apply / chained meta pages / manifest swap 的 PR，**本地 soak 至少
  过几个小时**再 merge。怀疑 flaky 就停下来查根因，不要重跑看是否复现。
- 新功能优先配一条 proptest 或 fault-injection 用例；没对应的测试，默认不接受。
- 禁止为了让 soak 过去绕过校验（关 assert、放宽 invariant check）。
- onyx 主仓里 NVMe 测试机也是这条门控的一部分：metadb 单干跑通的改动，可能在 onyx
  侧 4-shard concurrent commit 路径上暴露 22-94s stall（见 onyx 上 buffer head stuck
  的诊断记录）。phase4 的 perf 数据（READ ~96k IOPS、p99 174ms、p99.9 460ms，
  N=8 / 1024 packed_meta_batch_max_lbas）当前是已验证基线。

### Soak / metrics 快速入口

- `./dev.sh start 24h concurrent --restart-interval 2h --pipeline-depth 128`：
  低频重启 + 高 pipeline 压力；`concurrent` 映射到 `--onyx-concurrent-mix`。
- `METADB_SOAK_OPS_PER_CYCLE=1000000` 控制每个 cycle 的 op 数；`METADB_SOAK_THREADS`
  控制 child worker 数；`METADB_SOAK_PIPELINE_DEPTH` 控制每 worker 预排队深度。
- `METADB_SOAK_ONYX_MAX_PBA=100000000` 控制 Onyx-mix 的随机 PBA 空间；小值（如
  256）只用于 pathological dedup / refcount 热点压力。
- `./dev.sh metrics` tail 当前 run 的 `metrics.jsonl`。
- `./dev.sh metrics-summary [run-dir|metrics.jsonl] [samples]` 把累计 counter 转成窗口内
  `tx/s`、`logical ops/s`、WAL batch size、fsync、gate wait、cache hit/miss 和瓶颈提示。
- 当前 small-tx soak 的主要用途是 crash / mutex / WAL 串行点暴露，不代表 Onyx flusher
  批量 metadata commit 的最终吞吐上限。评估 30w IOPS 需要 batch metadata workload。
- 2026-04-26 soak 显示小 `range_delete` 的 scan/apply 只有几十微秒，主要成本是
  `drop_gate` 等待 + WAL/fsync；discard / reclaim 后续按
  [`docs/ASYNC_RECLAIM_PLAN.md`](docs/ASYNC_RECLAIM_PLAN.md) 分阶段异步化。

## 代码风格

- 私有 helper 不加 doc comment，除非 WHY 不显然（锁序、fault-injection hook、不变式）。
- 模块顶部的 `//!` 说明**责任 + 并发模型**，别写"这个模块做 X"（代码已经告诉你了）。
- 新增公共 API 要在 `README.md` 的 "Public API at a glance" 里顺手加一行。
- 不要轻易引入新 crate。当前依赖：`parking_lot` / `xxhash-rust` / `lru` / `crc32c` /
  `rand` / `rand_chacha` / `tempfile`（test）/ `proptest`（test）。
- `unsafe` 需要写原因注释。目前只有 page_store / AlignedBuf 几处，边界明确。

## 和 onyx-storage 的关系

- onyx-storage 在 `/root/onyx_storage`，是 metadb 的**唯一 client**。metadb 就是 onyx 的
  定制元数据引擎，**接受为 onyx 语义下沉做 API 形状让步**（fused WalOp、头 8B 即 pba
  的 L2pValue 布局契约、`atomic_batch_*`、snapshot-aware refcount 规则等），不再为
  "抽象的通用 db" 保留中立接口。
- onyx 的 meta 适配层在 [`/root/onyx_storage/src/meta/`](../src/meta/)：`backend::metadb`
  是唯一 backend，`store` 是给 flusher / writer / cleaner 用的高层封装。onyx 用字符串
  `VolumeId`、metadb 用 `VolumeOrdinal`，由 `MetadbBackend` 维护双向映射。
- **施工规格**：[`docs/ONYX_INTEGRATION_SPEC.md`](docs/ONYX_INTEGRATION_SPEC.md)。
  涵盖 WalOp / Db API、必须守住的不变量、测试矩阵、性能目标。API 演进继续遵照此文档，
  避免"先做最干净的接口"再返工。
- **整合实施进度**：[`docs/ONYX_INTEGRATION_PLAN.md`](docs/ONYX_INTEGRATION_PLAN.md)
  自维护 session 拆解 / 退出判据。
- 父项目的 CLAUDE.md（`/root/onyx_storage/CLAUDE.md`）讲 ublk / buffer / packer / GC /
  dedup pipeline 等存储层面的东西，和 metadb 内部约束不重叠。切 `cd /root/onyx_storage`
  工作时读那边的 CLAUDE.md。

## 当前不要再做的方向（实测撤回，避免重复踩）

- **L2P read view 改 ArcSwap 发布**：失去"apply 前空 overlay + 独占 mutation"后 COW
  克隆暴涨，`l2p_remap` apply 累计时间膨胀 4×，READ p99 从 ~338ms 飙到 1.15s。源码已
  撤回，仅留实验数据。
- **multi_get 解码进读路径输出 buffer**：`read_submit.meta_get` 反而暴涨到 9.44s，
  READ 跌到 42k。源码已撤回。
- **N=4 dedup_shards 当默认值**：`apply_wait_max` 曾到 3.55s，是不稳定平衡点。默认走
  `dedup_shards=8`。
- **leaf-pin（pin L2P leaf 页）**：metrics 没显示是主瓶颈前不要做，复杂度大于收益。
  保留为 deferred TODO（参见 user memory `metadb_leaf_pin_todo`）。
