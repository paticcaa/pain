# Pain 对象 ID 提案

> **已实现首版编号与编解码。** `FileID` 固定为 16 字节，`ChunkID` 固定为 24 字节。当前实现覆盖部署编号、成员与 Pool 目录、分片内文件和 Chunk 分配，以及 Oni 按指定 ID 幂等创建。PG 选择与盘位授权随放置和磁盘提案继续实现。

**设计目标是由 Asura 统一分配 FileID 和 ChunkID。** 创建文件时，Asura 把集群号、Pool 号、创建分片号和分片内序号编码进 `FileID`。分配 Chunk 时，Asura 先选 PG，再为每个副本或 EC 分片分配一个完整的 `ChunkID`。胖 SDK 按分配结果并行访问 Oni，Oni 直接用收到的 ID 创建和查找数据。

## 当前实现范围

- [pctl](../pctl/src/store.rs) 在同一管理目录下保存集群号分配进度。不同管理端需要自行协调互认集群的编号。[Yama](../src/yama/topology.cc) 持久化集群、成员、初始化状态、Pool 和分片放置方案。Yama 重启后重新探测已注册的节点。
- [Asura](../src/asura/namespace.cc) 把分片内最后分配的 FileID 和文件记录放在同一次提交中。删除不回退进度。重放、快照恢复和跨 Pool 路由都校验所属编号。拆分、迁移和改名仍属后续设计。
- [FileID](../src/base/file_id.cc) 和 [ChunkID](../src/base/chunk_id.cc) 使用下述布局编解码。[Oni](../src/oni/bank.cc) 的 `CreateChunk` 接收指定 ID 和目标 `OniID`，校验集群和 Oni 身份，保留已有负载。低层接口可通过 [sad](../src/sad/oni.cc) 验证。现有本地 Store 的记录格式见[集群与 Pool](../docs/cn/cluster-and-pools.md)。
- [Asura Leader](../src/asura/chunk_allocation.cc) 处理 `NewChunk` 和 `SealAndNewChunk` 时，为三个副本生成各自的 `ChunkID`，连同 PG 版本和有序的副本位置一起写入 Raft。每个位置只记录 `oni_id` 和 `disk_index`。`CheckInChunk` 沿用这份布局。当前由测试注入模拟 PG。Yama 的 PG 管理、盘位授权、写租约及 SDK 数据流仍属目标行为。

## FileID 和 ChunkID

```text
FileSeq = Reserved (8) | PartitionID (16) | LocalSeq (40)
FileID  = ClusterID (32) | PoolID (32) | FileSeq (64)
ChunkID = FileID (128) | ChunkIndex (32) | PGID (24) | ReplicaIndex (8)
```

括号内为位数。`FileSeq` 的最高 8 位（63–56）预留给未来功能。低 56 位连续存放**创建文件时的 PartitionID**（55–40）和分片内递增的 `LocalSeq`（39–0）。

`ChunkID` 的前 16 字节完整保留 `FileID`，后 8 字节区分文件内的 Chunk、所在 PG 和副本位置。解析这些字段无需查询 Asura 或 Yama。

| 字节范围（左闭右开） | 字段 | 取值范围 |
| --- | --- | --- |
| `[0, 4)` | ClusterID | 1 至 2³² − 1 |
| `[4, 8)` | PoolID | 1 至 2³² − 1 |
| `[8, 9)` | Reserved | 首版固定为 0 |
| `[9, 11)` | PartitionID | 1 至 65,535 |
| `[11, 16)` | LocalSeq | 1 至 1,099,511,627,775 |
| `[16, 20)` | ChunkIndex | 0 至 2³² − 1 |
| `[20, 23)` | PGID | 1 至 16,777,215 |
| `[23, 24)` | ReplicaIndex | 0 至 255 |

各字段为无符号整数，采用大端序。最后 4 字节按 `(PGID << 8) | ReplicaIndex` 编码。内存、RPC 和落盘均使用同一份 24 字节的 `ChunkID`，字段间无填充。协议和存储记录在 ID 外标明格式版本。

### 预留位

- Asura 创建文件时将 `Reserved` 置零，只递增 `LocalSeq`。序号耗尽时停止分配，禁止向 `PartitionID` 进位。
- 这 8 位暂不指定用途。未来只用于文件创建时确定、此后不变的属性。启用新功能时保持全零的语义和已有 ID 不变。
- 存储、转发和比较 ID 时保留全部位。需要解释 ID 的组件遇到不支持的扩展时返回 `PAIN_ERR_UNIMPLEMENTED`，禁止清零后继续访问。
- 同一 Pool 内按 `FileID` 的原始字节排序时，先比较 `Reserved`，再比较 `PartitionID` 和 `LocalSeq`。业务逻辑不得依赖此顺序推断文件创建顺序，也不能假设同一创建分片的文件在排序后连续。

### 编码示例

同一文件可以按 [Chunk 放置提案](file-storage-and-placement.md) 依次使用 PG 7、12、7。仅靠 `FileID + PGID + ReplicaIndex`，第一个和第三个 Chunk 的同号副本会重名。因此保留文件内的 `ChunkIndex`。

以 `FileID` 为 `F` 的三副本文件为例。每行代表一个逻辑 Chunk，右侧三列是 Asura 分配的三个 `ChunkID`。

| ChunkIndex | PGID | 副本 0 | 副本 1 | 副本 2 |
| --- | --- | --- | --- | --- |
| 0 | 7 | `(F, 0, 7, 0)` | `(F, 0, 7, 1)` | `(F, 0, 7, 2)` |
| 1 | 12 | `(F, 1, 12, 0)` | `(F, 1, 12, 1)` | `(F, 1, 12, 2)` |
| 2 | 7 | `(F, 2, 7, 0)` | `(F, 2, 7, 1)` | `(F, 2, 7, 2)` |

假设 `ClusterID = 1`、`PoolID = 2`，分片 3 为文件 `F` 分配 `LocalSeq = 42`。第三个 Chunk 的副本 1 编码如下，空格仅用于分隔字段。

```text
FileSeq      = 00 0003 000000002a
F            = 00000001 00000002 00 0003 000000002a
(F, 2, 7, 1) = 00000001 00000002 00 0003 000000002a 00000002 000007 01
```

首版中，分片 3 的最后一个合法 `FileSeq` 为 `00 0003 ffffffffff`。下一次分配返回 `PAIN_ERR_RESOURCE_EXHAUSTED`，不会进位到分片 4。

Asura 用 `(FileID, ChunkIndex)` 引用逻辑 Chunk，管理其偏移、长度和封存状态。Oni 用完整的 `ChunkID` 寻址单个副本。EC 沿用同一套编号，前 `k` 个位置存数据，后 `m` 个位置存校验。例如 EC 6+3 的数据片编号为 0–5，校验片为 6–8。

## 谁分配，何时改变

| 标识 | 分配方 | 作用域与生命周期 |
| --- | --- | --- |
| `ClusterID` | 部署时分配，Yama 持久化 | 需要互认对象 ID 的集群共用一个编号空间，编号不得重复。恢复同一集群时保留，重新建集群时换新 |
| `AsuraID`、`OniID` | Yama | 注册时按角色在集群内从 1 开始递增分配，使用 `uint32_t`。重启、变更 IP 或端口时沿用原编号 |
| `DiskIndex` | 管理员 | `add-disk` 时指定的 Oni 内固定盘号，使用 `uint16_t`，0 至 65,535 均有效。移除一块盘不改变其他盘号 |
| `PoolID` | Yama | 集群内递增分配，删除后不复用。同名 Pool 重建后换新 |
| `PartitionID` | Yama | Pool 内唯一，分片退役后不复用编号。不同 Pool 可使用相同的分片号 |
| `StorageClassID` | Yama | 即放置提案中的 `class_id`，在集群内标识一组生效配置，多个 Pool 可共享 |
| `PGID` | Yama | 集群内唯一。每个 PG 归属一个 StorageClass，退役后不复用编号 |
| `LocalSeq` | Asura | 每个 Partition 从 1 开始递增，删除文件后不回收。不同分片可以分配相同的本地序号 |
| `FileID` | Asura | 将预留位、创建分片的 `PartitionID` 和 `LocalSeq` 组合成 `FileSeq`，再加上集群和 Pool 标识。同一路径删除重建后换新 |
| `ChunkIndex` | Asura | 每个文件从 0 开始递增。已分配的序号不回收，允许有空洞，不能用当前 Chunk 数量反推 |
| `ReplicaIndex` | Asura | 按分配时的 PG 布局从 0 编号，对应固定的副本或 EC 分片位置。成员换盘、换机或地址排序变化都不改号 |

集群内用 `(OniID, DiskIndex)` 定位盘位，无需全局磁盘编号。`ReplicaIndex` 标识 PG 中的副本位置，`DiskIndex` 标识目标 Oni 上的盘位。二者通过 PG 成员映射关联。换盘时按[磁盘接入约定](oni-disks-and-raw-store.md)重新授权并更新绑定版本。`OniID`、`DiskIndex` 和绑定版本都不占用 `ChunkID` 的位宽。

### 文件编号与分片拆分

Yama 按 Pool 分配分片号，下发 `ClusterID`、`PoolID` 和 `PartitionID`。集群内用 `(PoolID, PartitionID)` 唯一标识分片。[Yama 心跳校验](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/src/yama/topology.cc#L134-L139)、[Asura 副本管理](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/src/asura/rsm.cc#L92-L103)和 SDK 路由都要带上 Pool 上下文。

Asura 按分片内的 Raft 日志顺序分配 `LocalSeq`，将分片已用的最大序号、文件记录和目录项一起持久化，无需向 Yama 申请文件号段。换主或恢复快照后从已提交的最大序号继续，不能根据当前存量文件推算进度。

假设文件 `F` 在[分片拆分](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/docs/cn/cluster-and-pools.md#L133-L145)时从分片 3 迁到新分片 8。

- `F` 的 `FileSeq` 仍为 `(0, 3, 42)`。已有的 `FileID` 和 `ChunkID` 全部保留，分片 8 为 `F` 分配新 Chunk 时也沿用原 `FileID`。
- 分片 3 保留原有计数进度。分片 8 为新建文件从 `(0, 8, 1)` 开始编号，之后分配到 `(0, 8, 42)` 也不会与 `F` 冲突。

SDK 按路径和最新分片表定位当前 Asura。仅凭 `FileSeq` 中的创建分片号无法确定当前路由。Asura 比对句柄中的完整 `FileID`，防止旧句柄写入同名新文件。同一 Pool 内改名保留原 ID，跨 Pool 复制产生新的 `FileID`。

## 一次 Chunk 分配

由文件所属 Partition 的 Asura Leader 负责分配。不同分片可独立分配，无需逐次向 Yama 申请编号。以下沿用 Pain `cef62a9` 的 [Asura](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/protocols/pain/proto/asura.proto) 和 [Oni](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/protocols/pain/proto/oni.proto) RPC 名称，参数和行为按本提案调整。

1. **请求分配。** 写者 SDK 通过 `NewChunk` 或 `SealAndNewChunk` 向 Asura 提交 `FileID` 和预期旧尾部的序号 `last_chunk_index`。首次分配时传 `-1`，序号 0 指向第一个 Chunk。Asura 按[旧尾部识别重试](file-storage-and-placement.md#按旧尾部识别重试)，无需独立的请求编号。
2. **准备分配。** Asura Leader 在提交 Raft 日志前[选择 PG](file-storage-and-placement.md#chunk-的-pg-选择)，确定 `ChunkIndex` 和副本布局。各副本的 `ChunkID` 由 `FileID`、`ChunkIndex`、`PGID` 和 `ReplicaIndex` 唯一确定。找不到可用 PG 时直接返回失败。
3. **应用一个 OP。** Leader 将预期旧尾部和分配结果写入同一个 OP。各副本在 `apply` 时复核文件和尾部。对于 `SealAndNewChunk`，先按 SDK 提供的 `last_chunk_size` 封存旧尾部并更新 `FileInfo.size`。两种操作都将新尾部标记为 `INIT`，与已分配的最大序号一起持久化。成功后，Asura 返回 `epoch` 和每个副本的 `(ChunkID, OniID, DiskIndex, 绑定版本)`。
4. **创建副本。** SDK 把 Asura 返回的 `ChunkID` 原样送给对应 Oni。Oni 校验集群、PG 成员版本、目标盘位、绑定版本和创建权限，按该 ID 执行 `CreateChunk`。
5. **确认创建。** 三个副本均已创建且可写后，SDK 发起 `CheckInChunk`，只提交 `FileID` 和 `ChunkIndex`。Asura 校验写租约及当前尾部，沿用已分配的 ID 和布局，提交 `INIT → OPEN`。SDK 收到成功响应后才能发起第一次追加。

[分配响应](../protocols/pain/proto/asura.proto)中的 `chunk_info` 描述一个逻辑 Chunk。`chunk_info.replicas` 的[每一项](../protocols/pain/proto/common.proto)把一个 `chunk_id` 和它对应的 `location` 放在一起。三副本对应三个不同的 ID，SDK 按每一项指定的目标发起创建。

**创建重试沿用原 ID。** 若只创建了部分副本，SDK 可以单独重试失败或结果未知的请求。相同的有效请求重复到达时，Oni 保留已有数据和封存状态。相同 ID 携带冲突参数时拒绝创建。Oni 重启后会以封存状态恢复已有副本，SDK 不能仅凭重试创建成功就认定副本仍可写。创建幂等不保证追加写幂等。

副本创建失败不会回退已提交的尾部。如果无法完成创建，写者可对 `INIT` 尾部调用 `SealAndNewChunk`，长度只能为 0。新尾部使用新序号，即使策略再次选中同一 PG，各副本的 `ChunkID` 也会变化。清理废弃副本时，需撤销创建权限并保留已用序号，防止迟到的创建请求恢复旧副本。

[写者故障切换](file-storage-and-placement.md#写者故障切换)时，Asura 确认接管后，新写者 SDK 用各副本的 `ChunkID` 调用 `QueryAndSealChunk`，以返回的已知最短长度封存 `OPEN` 尾部。SDK 通过 `SealAndNewChunk` 上报长度，在写打开时就申请新尾部。

当前 `FileInfo` 持久化完整的副本 ID 和布局。后续如需压缩元数据，可以只保存一次 `FileID`，每个逻辑 Chunk 记录 `ChunkIndex`、`PGID`、布局及版本等信息。Asura 可以据此还原整组 ID，无需为每个副本重复持久化相同的前缀。

## 修复与迁移

| 操作 | ID 的变化 |
| --- | --- |
| 已封存 Chunk 在同一个 PG 内替换故障成员 | 替换成员接手原 `ReplicaIndex`，沿用该位置的 `ChunkID`。新副本就绪后切换读路由 |
| 活跃 Chunk 所在 PG 发生故障 | 按放置提案安全封存，策略选择可写 PG，Asura 为新尾部分配新的 `ChunkIndex` 和一组新 ID |
| 将已封存 Chunk 迁往另一个 PG | 保留 `(FileID, ChunkIndex)`。Asura 按目标 `PGID` 分配新的一组 `ChunkID`，校验完成并切换引用后再回收旧副本 |

同一 PG 内修复时，新旧节点可能短暂持有相同的 `ChunkID`。写入和清理都要校验目标成员及 PG 成员版本 `epoch`。若同一逻辑 Chunk 从 PG 7 迁出后又迁回 PG 7，原 ID 会再次出现，PG 成员可能也没变。建议 Asura 每次迁移都递增该 Chunk 的放置版本，Oni 将它随副本保存，拒绝上一次迁移遗留的删除请求。两种版本都随请求单独传递，不占用 ID 位宽。

## 容量与兼容

- 每个 Pool 累计可分配 65,535 个分片号。现有 [`Partition.id`](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/protocols/pain/proto/common.proto#L96-L97) 可保留 `uint32` 类型。Yama 分配、Asura 编码和存量迁移都须检查 16 位上限，超出范围的旧分片号需先在所属 Pool 内重新映射。
- 每个分片累计可分配 1,099,511,627,775 个文件序号。按每秒创建 1,000 个文件估算，约可用 35 年。序号耗尽只影响该分片创建新文件，已有文件仍可读写和分配 Chunk。
- 每个文件最多分配 2³² 个 Chunk，已放弃的分配也消耗序号。现有 [`ChunkInfo.index`](../protocols/pain/proto/common.proto) 为 `uint64`，编码前必须检查范围。
- 每个集群累计最多分配 16,777,215 个 PG。每个 PG 最多有 256 个副本或 EC 分片位置。副本数或 `k + m` 超过 256 时返回 `PAIN_ERR_INVALID_ARGUMENT`。
- 编号耗尽时，按[错误码提案](error-codes.md)返回 `PAIN_ERR_RESOURCE_EXHAUSTED`。禁止截断或回绕。最后一个合法编号分配成功后，重试该请求仍返回原结果。

[基线版本的集群和 Pool 使用 UUID](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/src/yama/topology.cc#L73-L95)。迁移时为它们分配独立的 32 位编号并持久化对应关系，直接截断 UUID 会产生碰撞风险。

Pain `cef62a9` 的 [`ObjectId`](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/include/pain/base/object_id.h) 只用分片号和 UUID 标识对象，[Oni 创建 Chunk 时还会自行生成 ID](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/src/oni/bank.cc#L32-L42)。旧 ID 本身无法还原集群、Pool、PG 和副本位置。迁移时需结合权威元数据建立对应关系，不能直接把旧 ID 解释成新格式。

[基线版本的 Yama 重启会丢失内存状态](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/docs/cn/cluster-and-pools.md)。当前版本已持久化现有目录和编号，暂不提供从旧 UUID 格式就地迁移的工具。引入存储类和 PG 时，还需持久化它们的映射和分配进度。
