# 文件存储选项与 Chunk 放置提案

> **当前进度**　已定义 [C++ OpenOptions](../include/pain/pool.h) 和 [Asura OpenFile 协议](../protocols/pain/proto/asura.proto)，两端共用参数校验。省略存储选项时可创建或打开文件。显式指定合法的冗余或故障域时，Asura 返回 `PAIN_ERR_UNIMPLEMENTED`，不会创建文件。[Asura](../src/asura/chunk_allocation.cc) 已实现 `NewChunk`、`CheckInChunk` 和 `SealAndNewChunk` 的元数据操作，测试使用模拟 PG。存储类、真实 PG 放置、写租约和 SDK 故障恢复仍在设计中。

应用在 `Pool::open` 创建文件时指定副本数或纠删码（EC）参数，还可以要求跨主机、跨机架，或让系统根据可用拓扑自适应放置。未指定的选项取自 Pool 默认值。系统按需创建和复用内部存储类（StorageClass），由放置策略为每个 Chunk 选择可写的放置组（Placement Group，PG）。应用无需创建 StorageClass、选择 PG 或指定存储节点。

设计基于 Pain `cef62a9` 的[集群与 Pool 模型](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/docs/cn/cluster-and-pools.md)和 [C++ Pool 接口](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/include/pain/pool.h)。下文把按路径打开的追加写 Stream 称为 File。

## 为什么按文件选择

以同一数据库的两个文件为例。应用为 `/db/t042/wal` 选择跨机架三副本，为 `/db/t042/archive` 选择 EC 以降低存储开销。两者可以共享路径空间和元数据分片。拆成两个 Pool 会让应用额外维护路径到 Pool 的映射，也会为每个 Pool 建立独立的元数据 Raft 组。

**元数据副本和数据副本分别配置。** `PoolOptions::replica_count` 继续决定每个 Partition 在 Asura 上的 Raft 副本数。文件的冗余选项决定 Chunk 在 Oni 上的布局。调整其中一项不改变另一项。Pool 的路由已就绪，也不能保证集群已有足够的主机或机架写入某个文件。

## 应用接口

`Pool::open(path, options, &file)` 使用 `OpenOptions` 指定打开方式和创建参数。错误名称沿用 [Pain 错误码提案](error-codes.md)。

| 打开方式 | 原调用的标志 | 路径不存在 | 文件已存在 |
| --- | --- | --- | --- |
| `kRead`（默认） | `O_RDONLY` | `PAIN_ERR_NOT_FOUND` | 只读打开 |
| `kAppend` | `O_WRONLY` | `PAIN_ERR_NOT_FOUND` | 打开并追加 |
| `kCreate` | `O_CREAT \| O_WRONLY` | 创建并获得追加句柄 | `PAIN_ERR_ALREADY_EXISTS` |

下面的调用相互独立，省略状态检查和句柄释放。包含存储选项的示例展示放置接入后的用法。

```cpp
pool->open("/db/t042/data", {.mode = OpenMode::kCreate}, &file);

pool->open("/db/t042/sst", {
    .mode = OpenMode::kCreate,
    .redundancy = Replication{3},
    .failure_domain = FailureDomain::kAuto,
}, &file);

pool->open("/db/t042/wal", {
    .mode = OpenMode::kCreate,
    .redundancy = Replication{3},
    .failure_domain = FailureDomain::kRack,
}, &file);

pool->open("/db/t042/archive", {
    .mode = OpenMode::kCreate,
    .redundancy = ErasureCoding{6, 3},
    .failure_domain = FailureDomain::kHost,
}, &file);

pool->open("/db/t042/wal", {.mode = OpenMode::kAppend}, &file);
pool->open("/db/t042/wal", {}, &file);
```

### 创建时解析，打开时沿用

- `mode` 只影响本次打开。已有的 `FileInfo.mode` 仍表示文件权限。
- 只有 `kCreate` 接受 `redundancy` 和 `failure_domain`。在 `kRead` 或 `kAppend` 中传入任一项返回 `PAIN_ERR_INVALID_ARGUMENT`，避免调用者误以为已经改变了文件布局。
- 冗余方式和故障域分别继承默认值。多副本和 EC 互斥，显式选择 EC 后不再使用 Pool 的默认副本数。副本数、`k`、`m` 均须为正数。按[对象 ID 提案](object-ids.md)的 8 位 `ReplicaIndex` 编码，数据副本数或 `k + m` 不能超过 256。非法组合返回 `PAIN_ERR_INVALID_ARGUMENT`。
- 省略 `failure_domain` 表示继承 Pool 的默认策略。显式指定 `kAuto` 表示选择自适应策略。若 Pool 默认是 `kRack`，这两种写法的行为就不同。
- 创建成功时固定生效配置。后续修改 Pool 默认值只影响新文件。即使文件尚未写入第一个 Chunk，重新打开也沿用创建时的配置。存量文件改策略及数据转换另行设计。
- 当拓扑或容量无法满足硬约束时，明确报告失败。系统不得自行减少副本、放宽显式隔离要求或更改 EC 参数。

## 故障域与自适应放置

对多副本文件，`kHost` 要求每个副本位于不同主机，`kRack` 要求每个副本位于不同机架。建议 `kAuto` 保留跨主机的最低要求，并尽量把副本分散到更多机架。应用需要保证每个副本都在独立机架上时，应显式选择 `kRack`。

以三副本为例，假设各主机均健康且容量充足，表中的数字表示每个机架承载的副本数。

| 可用拓扑 | `kAuto` 的优先布局 | `kRack` 的结果 |
| --- | --- | --- |
| 至少三个机架，各有可用主机 | `1 + 1 + 1` | `1 + 1 + 1` |
| 两个机架，共至少三台主机 | `2 + 1`，两个同架副本分属不同主机 | 机架不足 |
| 一个机架，至少三台主机 | `3`，分属三台主机 | 机架不足 |
| 只有两台主机，即使有多块磁盘 | 主机不足 | 机架不足 |

Yama 在创建、修复或调整 PG 时，先排除不满足冗余、主机隔离、健康和容量要求的布局。对 `kAuto`，优先选择**单个机架失效时损失副本最少**的布局，即最小化任一机架承载的最大副本数。并列时优先覆盖更多机架，再按剩余容量和负载择优。缺少机架标签时，不能把不同主机推断成独立机架。

**文件保存策略，PG 记录实际布局。** 集群从两个机架扩到三个机架后，Yama 可为同一个 `kAuto` 存储类增加 `1 + 1 + 1` 的 PG，逐步调整原有的 `2 + 1` 布局。已有活跃 Chunk 仍沿用原成员版本。运维时应能查看每个 PG 实际覆盖的主机和机架，不能仅凭 `kAuto` 推断容错能力。

EC 也可按单个机架失效时损失的分片数比较布局。例如 EC 6+3 在三个机架上按 `3 + 3 + 3` 分布，失去一个机架最多丢失三片。只有两个机架时，即使均衡到 `5 + 4`，丢失任一机架也会超过三片校验预算。EC 的最低隔离要求仍需评审。

## 对象归属与创建流程

| 对象 | 保存的关键信息 | 谁负责 |
| --- | --- | --- |
| Pool | 路径空间、元数据分片、默认数据冗余和故障域 | Yama 管理 Pool 和分片放置 |
| File | `file_id`、创建时解析出的 `class_id`、有序的 Chunk 引用 | Asura 在所属 Partition 内提交 |
| StorageClass | 不可变的有效配置、所属 PG 集合 | Yama 按需创建，集群内复用 |
| PG | `pg_id`、所属 `class_id`、成员、成员版本 `epoch`、可写状态 | Yama 放置、扩容和调度修复 |
| 逻辑 Chunk | `chunk_index`、文件内偏移、长度、状态、`pg_id` 和写入时的 `epoch` | Asura 分配各副本的 ID，管理引用和封存，Oni 按收到的 ID 保存数据 |

一个 PG 只属于一个 StorageClass，可以承载多个文件的 Chunk。一个文件可以使用所属 StorageClass 的多个 PG。文件路径决定元数据由哪个 Partition 服务，Chunk 的 PG 决定数据落在哪些存储成员上。迁移元数据分片无需移动 Chunk。

### 如何复用 StorageClass

Asura 用创建时生效的配置查找 StorageClass。多副本的键为 `(replication, replicas, failure_domain)`，EC 的键为 `(ec, k, m, failure_domain)`。显式配置和继承默认值得到相同的键时，复用同一个类。两个 Pool 可以共享同一组 PG，文件名和元数据仍各自独立。

自适应策略的键始终保留 `kAuto`。即使当前所有副本恰好都跨机架放置，它也和 `kRack` 分属两个类。拓扑变化时无需改写文件的 `class_id`。

例如，Pool A 默认采用跨主机三副本，Pool B 默认采用跨机架三副本。

| 文件 | 创建时显式指定 | 生效配置 | 内部归属 |
| --- | --- | --- | --- |
| A 中的 `/data` | 无 | 三副本，跨主机 | C1 |
| A 中的 `/wal` | 仅 `kRack` | 三副本，跨机架 | C2 |
| B 中的 `/wal` | 无 | 三副本，跨机架 | C2 |
| A 中的 `/archive` | 仅 `ErasureCoding{6, 3}` | EC 6+3，跨主机 | C3 |
| B 中的 `/sst` | 仅 `kAuto` | 三副本，自适应 | C4 |

这里假设两个 Pool 可以使用同一批物理资源。将来若引入专属资源范围，复用键还要包含该范围，避免跨越隔离边界。

### 首个文件和后续文件

1. SDK 按 Pool 内的路径找到 Asura。Asura 校验打开参数。只读和追加打开沿用已有文件的存储配置。仅在创建时，Asura 才补齐默认值并按生效配置查找本地缓存。
2. 缓存未命中时，Asura 请求 Yama 查找或创建 StorageClass。Yama 按配置键保证唯一性。多个 Asura 并发请求同一配置时得到同一个 `class_id`。
3. Yama 为新类预建一小批 PG，发布带版本的成员映射。创建 PG 只建立放置记录，不预留整组磁盘空间。Asura 缓存映射，后续分配不必逐次访问 Yama。
4. Asura 通过所属 Partition 的 Raft 组原子提交名称、文件标识和 `class_id`。同名并发创建只允许一次成功。提交失败时，已经建立的类仍可供其他文件复用。

建议在创建文件时检查拓扑能否满足硬约束。创建文件元数据时只引用存储类，SDK 在写打开时单独申请第一个 Chunk。

## Chunk 的 PG 选择

**同一文件的相邻 Chunk 可以使用同一 PG。** [放置策略](../src/asura/placement.h)决定每次新分配使用哪个 PG。即使 `pg_id` 和 `epoch` 都没变，新尾部也有独立的 `ChunkIndex` 和副本 ID。

Asura Leader 在提交 Raft 日志前完成放置决策。`NewChunk` 和 `SealAndNewChunk` 共用以下分配逻辑。

1. **核对旧尾部。** 确认请求来自当前写者，按[旧尾部识别重试](#按旧尾部识别重试)。命中重试时直接返回原结果，预期不符时拒绝请求。只有新分配才需要选 PG。
2. **筛选候选组。** 只考虑文件所属 StorageClass 中健康、可写且容量足够的 PG。故障切换时，排除包含故障成员的 PG。
3. **处理无可用组的情况。** 没有符合条件的 PG 时，直接返回分配失败，不提交 OP。若集群缺少所需故障域或容量，报告具体缺口。
4. **选择已有 PG。** 对 `kAuto`，Asura 按 Yama 发布的布局信息，优先使用故障隔离效果最好的候选组。隔离效果相同时，策略可结合剩余容量和写入负载分散请求。
5. **提交一个 OP。** Leader 将写租约信息、预期旧尾部的标识和已确定的[分配结果](object-ids.md)写入 OP。分配结果包括 `ChunkIndex`、`pg_id`、`epoch` 和有序的副本布局。换尾时，同一个 OP 还携带 SDK 提供的旧尾部长度。

各副本在 Raft `apply` 时只使用 OP 和按日志顺序得到的分片状态。先复核写者和预期旧尾部，命中重试时沿用已生效的结果。只有新分配才校验新序号并写入元数据。首次应用和日志重放都不依赖本地时钟，也不根据心跳、容量或负载重新选 PG。

### 按旧尾部识别重试

同一份有效写租约下，一个旧尾部只能有一个直接后继。Asura 用 `(FileID, ChunkIndex)` 标识逻辑尾部。首次分配时 `NewChunk` 传 `last_chunk_index = -1`，表示没有旧尾部。重试仍传 `-1`。已有尾部时，`last_chunk_index` 指向旧尾部，序号 0 代表第一个 Chunk。`SealAndNewChunk` 还通过 `last_chunk_size` 上报旧尾部的有效长度。序号允许有空洞，前后关系按文件的 Chunk 列表判断。

| 文件当前状态 | 处理方式 |
| --- | --- |
| 预期旧尾部的直接后继是当前尾部，状态为 `INIT` 或 `OPEN` | 返回该后继的原分配结果和当前状态。`SealAndNewChunk` 还要求请求长度与旧尾部的封存长度一致 |
| `NewChunk` 的预期尾部与实际尾部一致，且为空或已 `SEALED` | 分配一个 `INIT` 的尾部 |
| `SealAndNewChunk` 指定的 Chunk 仍是当前未封存的尾部 | 按请求长度封存旧尾部并分配新的 `INIT` 尾部。若 Asura 记录的旧尾部状态为 `INIT`，只接受 `last_chunk_size = 0` |
| 其他情况，包括长度冲突或后继已封存 | 拒绝请求，保留现有元数据 |

例如，SDK 请求将 Chunk 7 封存为 100 字节，Asura 已提交并分配了 Chunk 8。响应丢失后，SDK 仍用 7 和 100 重试，即使此时没有可写 PG，也会得到原来的 Chunk 8。若文件已经写到 Chunk 9，Asura 拒绝这次迟到的重试。

### 一次故障切换

假设某个三副本存储类有以下三个 PG，H1 至 H6 分别代表六台主机。

| PG | 成员 |
| --- | --- |
| 7 | H1、H2、H3 |
| 12 | H2、H4、H5 |
| 23 | H3、H5、H6 |

正常情况下，一个文件的四个 Chunk 可以依次使用 `7 → 12 → 23 → 7`。如果写第二个 Chunk 时 H5 故障，PG 12 和 PG 23 都受影响。安全封存旧尾部后，第三个 Chunk 可以直接选择 PG 7，形成 `7 → 12 → 7`。

不同 PG 可以共享成员。只有三台可用主机时，跨主机三副本的所有 PG 都使用相同的主机组合。换组仍能细分将来的迁移任务，但无法靠换组避开任意一台主机故障。

## PG 的数量和生命周期

一个可写 PG 就能支持同一存储类连续分配 Chunk。Yama 根据该类的实际用量、写入负载和集群拓扑在后台增加 PG，避免每出现一个新配置就按整个集群容量创建一套 PG。

可以用下面的估算值确定扩容目标。设 `D` 为该类预计占用的物理字节数，已包含副本或校验开销，`W` 为每组成员数（副本数或 `k + m`），`B` 为每个 PG 在单个成员上的目标字节数。

```text
目标 PG 数 = max(1, ceil(D / (W × B)))
```

例如三副本类预计占用 96 TiB 物理空间，取 `B = 256 GiB`，目标为 128 个 PG。均匀分布在 24 个等容量成员上时，每个成员平均参与 16 个 PG。256 GiB 仅用于估算，实际取值需要根据迁移耗时和负载分布验证。

新 PG 就绪后即可接受分配。已有 Chunk 保留原 `pg_id`，存量均衡由 Yama 单独调度。回收 PG 前需要确认没有 Chunk 引用、在途分配或未完成的迁移。回收 StorageClass 时还要检查文件引用，包括尚未写入的空文件。首版可以先保留空组，待确认引用回收协议后再自动清理。

## 胖 SDK 与尾部切换

Pain 采用一写多读语义。同一文件可以有多个读者，同时只允许一个客户端持有写租约并写打开。SDK 缓存 Chunk 列表和所需的 PG 成员映射，正常读写直接访问 Oni。Asura 负责分配、封存和尾部切换，Yama 负责成员放置与后台修复。PG 用作共同放置和调度的单位，本提案不要求每个 PG 选举 Primary 或运行独立的 Raft 组。

### 文件长度和写打开

Asura 的 `FileInfo.size` 只累计已封存 Chunk 的有效长度。写者 SDK 始终在内存中维护文件的实时长度，包括 `OPEN` 尾部已追加的部分。分配和确认创建都不增加 `FileInfo.size`。

新尾部初始状态是 `INIT`。SDK 确认全部副本已创建且可写后，调用 [`CheckInChunk`](../protocols/pain/proto/asura.proto)，只提交 `FileID` 和 `ChunkIndex`。Asura 核对写租约及当前尾部，通过 Raft 将状态从 `INIT` 改为 `OPEN`。副本布局沿用分配记录。**SDK 收到确认成功的响应后才能发起第一次追加。**

确认响应丢失时，仍打算使用该尾部的 SDK 可以用同一写租约重试。若该尾部已经是 `OPEN`，Asura 直接返回成功。尾部已经封存、发生切换或写租约失效时，Asura 拒绝迟到的确认。

**SDK 一旦决定放弃某个 Chunk，就不再向它追加数据。** 即使随后收到 `CheckInChunk` 的成功响应，或换尾失败，SDK 也不会恢复对它的写入。放弃尚未写入的尾部时，SDK 用该尾部的标识和长度 0 请求换尾，无需上报状态。

普通写打开和强制写打开都在打开时申请新 Chunk。若上一个写者留下未封存的尾部，新写者先确定其有效长度，再通过 `SealAndNewChunk` 一次提交旧尾部的封存和新尾部的分配。

| 尾部状态 | 能确定的事实 | 写打开时的处理 |
| --- | --- | --- |
| `INIT` | 副本可能尚未创建、只创建了一部分，或已全部创建但尚未确认。SDK 还不能追加 | 调用 `SealAndNewChunk`，长度为 0 |
| `OPEN` | 全部副本曾经创建成功，尾部可能已有数据 | 通过 `QueryAndSealChunk` 取得各副本长度，用**已知最短长度**调用 `SealAndNewChunk` |
| `SEALED` 或文件没有 Chunk | 没有待定长的尾部 | 直接调用 `NewChunk` |

三副本采用 **3/3 写**。三个副本都写成功后，SDK 才向应用确认追加成功。恢复时无需等齐三份长度。Oni 成功返回的 0 参与计算，查询超时或返回 `PAIN_ERR_NOT_FOUND` 都不提供长度。定版本后，迟到的响应不能改变已封存的长度。3/2 写按第二短的长度定版本，本期不支持。

### 写者故障切换

1. Asura 先确认新写者可以接管，返回当前尾部及其副本信息。接管获准前，SDK 不能封存旧写者的副本。
2. 对 `OPEN` 尾部，新写者 SDK 按分配时的布局，向各 Oni 发起 [`QueryAndSealChunk`](../protocols/pain/proto/oni.proto)。Oni 在[同一把锁下](../src/oni/chunk.cc)封存副本并返回 `size`，对已封存的副本重试仍返回其长度。`QueryChunk` 仅查询当前状态，不能阻止后续追加。
3. SDK 取成功响应中最小的 `size`，通过 `SealAndNewChunk` 上报长度并申请新尾部。没有任何成功响应时，保留原尾部，不能按 0 字节换尾。
4. Asura Leader 为新尾部选定 PG 和布局后将长度和分配结果写入同一个 OP。`apply` 时复核写租约和旧尾部标识，按[分片当前记录](#按旧尾部识别重试)校验长度并处理重试。

如果此时没有可用 PG，写打开失败，Asura 不提交换尾 OP。已成功执行 `QueryAndSealChunk` 的 Oni 副本仍然封存。重试时可以再次查询这些副本，不能依据 Asura 的 `OPEN` 状态继续向旧尾部追加。

### 持有写租约时换尾

| 阶段 | 约束 |
| --- | --- |
| 活跃 Chunk | 固定写入时的 `(pg_id, epoch)` 和成员。成员变化后，SDK 不能套用新映射继续向同一尾部写入 |
| 封存与换尾 | SDK 直接向 Asura 发送 `SealAndNewChunk`。应用 OP 时，Asura 先将旧尾部的 `ChunkInfo.state` 设为 `CHUNK_STATE_SEALED`，按请求中的 `last_chunk_size` 固定其有效长度，再写入 OP 中已确定的新尾部。新尾部的起始偏移为旧尾部的 `offset + length` |
| 已封存 Chunk | 读取和修复以 Asura 记录的有效长度为界。Yama 可以在后台组织复制、校验和成员替换。新副本就绪后再切换读路由，旧映射保留到相关引用释放 |

一次换尾只提交一个 [`OpType::kSealAndNewChunk`](../src/asura/asura_op_factory.h)。旧尾部的封存状态、最终长度、`FileInfo.size` 和新尾部引用在[同一个事务](../src/common/rsm/txn_container.cc)中生效。此时 `FileInfo.size` 等于新尾部的起始偏移。选不到可用 PG 时，旧尾部元数据保持不变。

正常换尾时 SDK 已知有效长度，`SealAndNewChunk` 全程无需访问 Oni。提交成功后可尝试通知 Oni 封存旧副本，无需等待响应，通知失败也不影响换尾结果。SDK 拿到新 `ChunkInfo` 后才向 Oni 创建新副本。随后发起的 `CheckInChunk` 单独提交，只确认新尾部的副本已创建。

SDK 从 Yama 的 [`GetCluster`](../protocols/pain/proto/yama.proto) 获取 Oni 地址，在集群内按 `oni_id` 缓存 `endpoint`，未命中或地址失效时刷新。发现 PG 成员映射过期时，SDK 应刷新路由并确认尾部状态。即使缓存中仍有旧成员地址，也不能绕过封存或写权限校验。

[WAS 论文第 4.3 节](https://sigops.org/s/conferences/sosp/2011/current/2011-Cascais/printable/11-calder.pdf#page=5)描述了活跃 Extent 的 Primary 如何排序并协调复制。对 Pain 的 3/3 写，建议由持有写租约的 SDK 分配偏移，向三个副本并行追加，全部持久化后按偏移顺序确认。写权限失效、部分成功和超时重试的处理仍需评审。Chunk 分配幂等本身不能保证一次 Append 只生效一次。

## 评审时需要确定的边界

| 问题 | 建议与影响 |
| --- | --- |
| Pool 的初始数据默认值从何而来 | 建议由集群提供默认冗余和故障域，建池时可覆盖。具体初始值待定，不能从元数据副本数推导 |
| `kAuto` 的最低隔离要求 | 多副本建议至少跨主机。主机数不足时返回失败，避免同一主机故障导致多个副本同时丢失。是否允许同主机跨盘另行评审 |
| 写租约如何交接 | 需要保证旧写者的迟到请求不会在接管后生效。PG 成员版本与写租约分别校验 |
| 写打开何时向应用返回成功 | 建议等新尾部 `CheckInChunk` 成功后返回，避免将副本创建失败推迟到第一次追加 |
| `OPEN` 尾部没有任何已知长度时如何报错 | 所有目标都明确返回不存在时应排查副本丢失。查询超时只能说明暂时无法确定长度。两种情况都不能按 0 字节封存 |
| SDK 如何判断重试创建的副本是否可写 | [Oni 重启后恢复的副本](../src/oni/chunk.cc)已经封存，重试创建仍可能成功。建议在 `CreateChunkResponse` 中返回 `sealed`，让 SDK 在确认前识别已封存的副本 |
| EC 如何处理活跃尾部 | 比较直接写 EC 和先写多副本、封存后转码。后者需要单独记录临时布局及转换进度，读取必须服从 Chunk 的实际布局 |
| 故障域如何约束 EC | 三副本跨机架要求三个不同机架。EC 6+3 若要求每片独占一个主机故障域，则至少需要九台主机。若仅要求容忍一台主机故障，需要另定每台主机的分片上限 |
| 如何确认盘位仍绑定原设备 | Asura 记录 `(OniID, DiskIndex)` 定位盘位。[Oni 在线加盘与裸盘存储讨论稿](oni-disks-and-raw-store.md)建议另行校验绑定版本。即使同一主机有多块盘或多个 Oni，跨主机约束也只能把它计作一个故障域 |
| 如何恢复放置记录 | 基线版本的 Yama 只维护内存状态。实现前需确定如何持久化并恢复类、PG、成员版本和在途任务，避免旧引用指向新分配的同名资源 |

## 验收场景

| 场景 | 预期结果 |
| --- | --- |
| 用 `{}` 打开不存在的路径，或在 `kAppend` 中指定副本数 | 分别返回 `PAIN_ERR_NOT_FOUND` 和 `PAIN_ERR_INVALID_ARGUMENT`，不创建文件或存储类 |
| 不同 Partition 的 Asura 首次并发使用相同配置 | 两个文件复用一个存储类 |
| 两个客户端同时在同一 Pool 创建同一路径 | 只创建一个文件，另一请求返回 `PAIN_ERR_ALREADY_EXISTS` |
| 创建空文件后修改 Pool 默认值，再首次写入 | 原文件沿用创建时配置，新文件按新默认值解析 |
| Pool 默认 `kRack`，两个机架各有两台可用主机 | 创建三副本文件时省略故障域会报告机架不足。显式选择 `kAuto` 可使用 `2 + 1` 布局 |
| 新增第三个机架，已有 `kAuto` 文件正在追加 | 存储类保持不变，活跃尾部不换成员。若下一次分配有合格的 `1 + 1 + 1` 组，优先选择该组 |
| 首次分配成功但响应丢失，写者仍持有租约 | 仍以空尾部重试，返回已分配的第一个 Chunk、PG 和各副本的 `ChunkID` |
| 三个副本都已创建，SDK 在发出 `CheckInChunk` 前崩溃 | 尾部仍为 `INIT`，没有发生过追加，写打开时按 0 字节封存 |
| 三个目标 Oni 都返回 `PAIN_ERR_NOT_FOUND` | `INIT` 可按 0 字节封存。`OPEN` 表明副本曾经存在，保留尾部并报告副本缺失，不能分配新 Chunk |
| `CheckInChunk` 已提交，响应丢失 | 同一租约下重试返回成功。若写者崩溃，恢复时按 `OPEN` 处理，不能凭响应丢失推断长度为 0 |
| 写者 SDK 崩溃，最后一个 `OPEN` Chunk 的三个副本分别为 120、100、120 字节 | 普通写打开和强制写打开都将有效长度定为 100 字节，定版本完成后才能分配新 Chunk |
| 两个副本返回 100、120 字节，第三个超时 | 按已知最短长度定为 100 字节。即使第三个副本事后返回 80，已封存的长度仍为 100 |
| 已封存 100 字节，当前尾部又成功追加了 20 字节 | 写者 SDK 的实时长度为 120，Asura 的 `FileInfo.size` 为 100。封存该尾部时更新至 120 |
| Leader 选定 PG 12 后，各副本看到的负载不同，重放时 PG 映射也已更新 | 所有副本都使用 OP 中 PG 12 的原始成员版本和布局，生成相同的 `ChunkID` |
| 有可写 PG，旧副本所在的 Oni 无法响应封存请求 | Asura 仍按 SDK 提供的长度封存旧尾部并分配新 Chunk |
| 三个副本中只有两个创建成功 | SDK 用原 `ChunkID` 重试创建第三个副本，全部可写后才发起 `CheckInChunk`，无需重新分配 |
| 第三个副本一直创建失败，写者决定放弃当前尾部 | 以旧尾部标识和长度 0 发起 `SealAndNewChunk`，一次提交封存旧尾部并分配新尾部。旧尾部仍为 `INIT` 时，非零长度请求失败且不修改元数据 |
| SDK 在首次追加前放弃尾部，随后收到迟到的 `CheckInChunk` 成功响应 | SDK 忽略该响应。即使尾部已转为 `OPEN`，仍可按 0 字节封存。若换尾先提交，Asura 拒绝迟到的 `CheckInChunk` 请求 |
| 只有旧尾部所在的 PG 可写 | 策略可再次选择该 PG。新尾部使用新的序号和本次选定的成员版本，旧尾部保留原布局 |
| 活跃 PG 故障，另一个 PG 含相同故障成员 | 两组都排除。安全换尾后可继续追加，已封存数据在后台修复 |
