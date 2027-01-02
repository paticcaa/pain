# Pain 设计提案

文件放置、对象 ID、Oni 磁盘和错误码四份提案以 [Pain `cef62a9`](https://github.com/paticcaa/pain/tree/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec) 为讨论基线。错误码已在 C++ SDK、服务端和命令行实现。对象 ID 已实现集群与节点编号、Pool 和分片编号、FileID 分配、ChunkID 编解码与按指定编号创建副本。已支持 Oni 注册、批量登记盘号和心跳上报。文件创建已支持 `OpenOptions` 接口和参数校验。显式存储策略暂时返回 `PAIN_ERR_UNIMPLEMENTED`。Asura 已实现三个 Chunk 分配与确认 RPC，测试使用模拟 PG。真实 PG 放置和设备接入仍在设计中。现有功能见[集群与 Pool 说明](../docs/cn/cluster-and-pools.md)。

| 提案 | 评审重点 |
| --- | --- |
| [pctl 守护进程、管理数据库与控制面事件](pctl-management-and-events.md) | 如何批量准备机器、让 daemon 独立于 Web 运行，以及如何保存和查询控制面事件 |
| [文件存储选项与 Chunk 放置](file-storage-and-placement.md) | 创建文件时如何选择副本或 EC、约束故障域，以及如何为每个 Chunk 选择可写的 PG |
| [对象 ID](object-ids.md) | 谁分配文件和副本的 ID，分片拆分、换盘和迁移时哪些字段保持不变 |
| [Oni 在线加盘与裸盘存储](oni-disks-and-raw-store.md) | Yama 如何登记盘号，Oni 如何上报、恢复和替换设备 |
| [错误码](error-codes.md) | SDK 和服务端如何传递错误，以及如何区分单次 RPC 超时与业务超时 |

## 同一文件再次使用 PG 7

假设只有 PG 7 可写，放置策略可以为一个三副本文件的前两个 Chunk 都选择 PG 7。Asura 用新的 `ChunkIndex` 区分同一文件在 PG 7 上的两个 Chunk，再用 `ReplicaIndex` 区分各自的三个副本。

如果分配已经提交但响应丢失，持有写租约的 SDK 携带同一个预期旧尾部重试。只要它的直接后继仍是当前未封存的尾部，Asura 就返回该后继的分配结果和当前状态。首次分配时，预期旧尾部为空。

拿到分配结果后，SDK 将每个 `ChunkID` 发给对应的 Oni。Oni 核对 `DiskIndex` 和绑定版本，避免同一盘号换盘后把旧请求写到新盘。三个副本创建成功后，SDK 向 Asura 发起 `CheckInChunk`，收到成功响应后才能追加。
