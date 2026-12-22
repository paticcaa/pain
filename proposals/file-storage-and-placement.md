# 文件存储选项与 Chunk 放置提案

> **评审草案**　以下接口和行为尚未实现。

应用在 `Pool::open` 创建文件时指定副本数或纠删码（EC）参数，还可以要求跨主机、跨机架，或让系统根据可用拓扑自适应放置。未指定的选项取自 Pool 默认值。系统按需创建和复用内部存储类（StorageClass），为同一文件的相邻 Chunk 选择不同的放置组（Placement Group，PG）。应用无需创建 StorageClass、选择 PG 或指定存储节点。

设计基于 Pain `cef62a9` 的[集群与 Pool 模型](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/docs/cn/cluster-and-pools.md)和 [C++ Pool 接口](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/include/pain/pool.h)。下文把按路径打开的追加写 Stream 称为 File。

## 为什么按文件选择

以同一数据库的两个文件为例。应用为 `/db/t042/wal` 选择跨机架三副本，为 `/db/t042/archive` 选择 EC 以降低存储开销。两者可以共享路径空间和元数据分片。拆成两个 Pool 会让应用额外维护路径到 Pool 的映射，也会为每个 Pool 建立独立的元数据 Raft 组。

**元数据副本和数据副本分别配置。** `PoolOptions::replica_count` 继续决定每个 Partition 在 Asura 上的 Raft 副本数。文件的冗余选项决定 Chunk 在 Oni 上的布局。调整其中一项不改变另一项。Pool 的路由已就绪，也不能保证集群已有足够的主机或机架写入某个文件。

## 应用接口

建议用 `OpenOptions` 收纳打开方式和创建参数，替换 `open(path, flags, &file)` 中的整数标志。错误名称沿用 [Pain 错误码提案](error-codes.md)。以下为 C++ 接口草案，省略头文件和命名空间。

```cpp
enum class OpenMode { kRead, kAppend, kCreate };
enum class FailureDomain { kAuto, kHost, kRack };

struct Replication {
    uint32_t replicas;
};

struct ErasureCoding {
    uint32_t k;  // 数据分片数
    uint32_t m;  // 校验分片数
};

using Redundancy = std::variant<Replication, ErasureCoding>;

struct OpenOptions {
    OpenMode mode = OpenMode::kRead;
    std::optional<Redundancy> redundancy;
    std::optional<FailureDomain> failure_domain;
};

// Pool 的成员函数
Status open(const char* path, const OpenOptions& options, FileStream** file);
```

| 打开方式 | 原调用的标志 | 路径不存在 | 文件已存在 |
| --- | --- | --- | --- |
| `kRead`（默认） | `O_RDONLY` | `PAIN_ERR_NOT_FOUND` | 只读打开 |
| `kAppend` | `O_WRONLY` | `PAIN_ERR_NOT_FOUND` | 打开并追加 |
| `kCreate` | `O_CREAT \| O_WRONLY` | 创建并获得追加句柄 | `PAIN_ERR_ALREADY_EXISTS` |

下面的调用相互独立，省略状态检查和句柄释放。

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

1. SDK 按 Pool 内的路径找到 Asura。Asura 校验打开参数。只读和追加打开直接读取已有文件记录。仅在创建时，Asura 才补齐默认值并按生效配置查找本地缓存。
2. 缓存未命中时，Asura 请求 Yama 查找或创建 StorageClass。Yama 按配置键保证唯一性。多个 Asura 并发请求同一配置时得到同一个 `class_id`。
3. Yama 为新类预建一小批 PG，发布带版本的成员映射。创建 PG 只建立放置记录，不预留整组磁盘空间。Asura 缓存映射，后续分配不必逐次访问 Yama。
4. Asura 通过所属 Partition 的 Raft 组原子提交名称、文件标识和 `class_id`。同名并发创建只允许一次成功。提交失败时，已经建立的类仍可供其他文件复用。

建议在创建文件时检查拓扑能否满足硬约束，首次写入时再分配第一个 Chunk。空文件只引用存储类。创建成功不预留写入容量。

## 每次分配 Chunk 都换 PG

**同一文件的相邻 Chunk 必须使用不同的 `pg_id`。** 首次写入、写满、主动封存后续写和故障切换都从已有 PG 中选择。允许后续轮次复用较早的 PG。仅改变同一 PG 的 `epoch` 不算换组。

Asura 按以下顺序选择并记录放置结果。

1. **识别重试。** 如果同一分配请求已提交，沿用原 Chunk、PG 和各副本的 `ChunkID`，避免因响应丢失而多分配一个 Chunk。
2. **筛选候选组。** 只考虑文件所属 StorageClass 中健康、可写且容量足够的 PG。排除上一个 Chunk 的 PG。故障切换时还要排除包含故障成员的其他 PG。
3. **处理无可用组的情况。** 刷新映射后仍只有上一个 PG 可用时，等待新组就绪或返回可重试错误。若集群缺少所需故障域或容量，报告具体缺口。
4. **选择已有 PG。** 对 `kAuto`，Asura 按 Yama 发布的布局信息，优先使用故障隔离效果最好的候选组。在隔离效果相同的组中，优先选本轮尚未用过的组，结合剩余容量和写入负载分散请求。跨轮次也要排除上一组。
5. **提交分配。** Asura 按[对象 ID 提案](object-ids.md)分配文件内的 `ChunkIndex` 和每个副本或 EC 分片的 `ChunkID`。提交时再次校验预期尾部，同时记录分配请求标识和结果。提交成功后，SDK 将各个 `ChunkID` 原样转发给对应的 Oni 创建副本。副本就绪后才能发布可写尾部，并发请求不能为同一旧尾部发布两个新尾部。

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

建议每个活跃存储类以至少两个可写 PG 为起点，满足连续分配换组的要求。一个 PG 可反复接收 Chunk。Yama 根据该类的实际用量、写入负载和集群拓扑在后台增加 PG，避免每出现一个新配置就按整个集群容量创建一套 PG。

可以用下面的估算值确定扩容目标。设 `D` 为该类预计占用的物理字节数，已包含副本或校验开销，`W` 为每组成员数（副本数或 `k + m`），`B` 为每个 PG 在单个成员上的目标字节数。

```text
目标 PG 数 = max(2, ceil(D / (W × B)))
```

例如三副本类预计占用 96 TiB 物理空间，取 `B = 256 GiB`，目标为 128 个 PG。均匀分布在 24 个等容量成员上时，每个成员平均参与 16 个 PG。256 GiB 仅用于估算，实际取值需要根据迁移耗时和负载分布验证。

新 PG 就绪后即可接受分配。已有 Chunk 保留原 `pg_id`，存量均衡由 Yama 单独调度。回收 PG 前需要确认没有 Chunk 引用、在途分配或未完成的迁移。回收 StorageClass 时还要检查文件引用，包括尚未写入的空文件。首版可以先保留空组，待确认引用回收协议后再自动清理。

## 胖 SDK 与尾部切换

SDK 缓存 File 的 Chunk 列表和所需的 PG 成员映射，正常读写直接访问 Oni。Asura 协调分配、封存和尾部切换。Yama 负责成员放置与后台修复。PG 用作共同放置和调度的单位，本提案不要求每个 PG 选举 Primary 或运行独立的 Raft 组。

| 阶段 | 约束 |
| --- | --- |
| 活跃 Chunk | 固定写入时的 `(pg_id, epoch)` 和成员。成员变化后，SDK 不能套用新映射继续向同一尾部写入 |
| 封存与换尾 | Asura 协调 Oni 停止旧尾部的写入，确定包含全部已确认追加的连续前缀。旧尾部最终长度与新尾部引用一起提交。无法确认安全边界时暂停切换 |
| 已封存 Chunk | 内容和长度不再改变。Yama 可以在后台组织复制、校验和成员替换。新副本就绪后再切换读路由，旧映射保留到相关引用释放 |

SDK 发现成员映射过期时，应刷新路由并确认尾部状态。即使缓存中仍有旧成员地址，也不能绕过封存或写权限校验。

[WAS 论文第 4.3 节](https://sigops.org/s/conferences/sosp/2011/current/2011-Cascais/printable/11-calder.pdf#page=5)描述了活跃 Extent 的 Primary 如何排序并协调复制。对 Pain 的多副本写入，建议评估由持有独占写权限的 SDK 分配偏移，向全部副本并行追加，所有副本持久化后按偏移顺序确认。该方案仍需评审写权限失效、部分成功和超时重试的处理。Chunk 分配幂等本身不能保证一次 Append 只生效一次。

## 评审时需要确定的边界

| 问题 | 建议与影响 |
| --- | --- |
| Pool 的初始数据默认值从何而来 | 建议由集群提供默认冗余和故障域，建池时可覆盖。具体初始值待定，不能从元数据副本数推导 |
| `kAuto` 的最低隔离要求 | 多副本建议至少跨主机。主机数不足时返回失败，避免同一主机故障导致多个副本同时丢失。是否允许同主机跨盘另行评审 |
| 谁拥有写权限 | 优先评估单 Writer。若允许多个 SDK 并发追加，需要明确由谁排序。PG 成员版本与写权限版本分别校验 |
| EC 如何处理活跃尾部 | 比较直接写 EC 和先写多副本、封存后转码。后者需要单独记录临时布局及转换进度，读取必须服从 Chunk 的实际布局 |
| 故障域如何约束 EC | 三副本跨机架要求三个不同机架。EC 6+3 若要求每片独占一个主机故障域，则至少需要九台主机。若仅要求容忍一台主机故障，需要另定每台主机的分片上限 |
| PG 成员用什么标识 | [Oni 在线加盘与裸盘存储讨论稿](oni-disks-and-raw-store.md)建议用 `(OniID, DiskIndex)` 定位盘位，另行校验绑定版本。即使同一主机有多块盘或多个 Oni，跨主机约束也只能把它计作一个故障域 |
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
| 分配结果已经提交，SDK 未收到响应 | 重试得到同一个 Chunk、PG 和各副本的 `ChunkID`。下一次独立分配才换组 |
| 只有上一组可写，且其成员版本刚更新 | 不分配到同一 `pg_id`，也不降低冗余要求 |
| 活跃 PG 故障，另一个 PG 含相同故障成员 | 两组都排除。安全换尾后可继续追加，已封存数据在后台修复 |
