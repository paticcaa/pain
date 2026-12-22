# Oni 在线加盘与裸盘存储

> **当前进度**　已实现 Oni 注册、批量登记盘号和心跳上报。Oni 用内存模拟本机盘位。设备接入、授权、盘上格式和放置仍在讨论中。

建议在 Oni 内实现面向 Chunk 的用户态文件系统 `RawStore`。每块裸盘独立管理空间、索引和恢复日志。文件路径、目录、权限及文件到 Chunk 的映射继续由 Asura 管理。应用仍通过胖 SDK 读写，无需在操作系统中挂载裸盘，也无需为每个 Chunk 创建宿主机文件。

## 从注册 Oni 到在线加盘

**Yama 在 `add-oni` 时分配 `OniID`，管理员可以同时指定初始盘号，之后通过 `add-disk` 单独或批量添加。** 下例的 `oni_id` 取自 `add-oni` 返回的节点编号，参见[部署指南](../docs/cn/deployment.md#注册-oni-和批量加盘)。

```bash
pctl add-oni 10.0.0.1:8101 --cluster dev --host host01 --rack rack01 --region east --zone a --disks 0,2
pctl add-disk --cluster dev --oni "$oni_id" --index 0,2,5
```

位置从大到小依次为地域（Region）、可用区（Zone）、机架（Rack）和主机（Host）。一台主机可运行多个 Oni。主机名在集群内标识同一台主机，其他层级可省略。Yama 记录这些标签，缺失的标签表示未知，后续由放置策略使用。

`OniID` 在集群内从 1 开始递增分配。`DiskIndex` 是 Oni 内的 16 位固定盘号，0 合法，允许跳号。Yama 持久化节点和登记的盘号。重试同一批次保留原编号。

Yama 与 Oni 分别提供 `AddDisk`。Oni 独立记录本机盘号，无需核对 Yama 授权。每次心跳汇报当前盘号，Yama 核对已登记的集合。例如 Oni 汇报 0、2、5，Yama 只登记了 0 和 2，则返回 `PAIN_ERR_NOT_FOUND` 并指出 5，照常更新 0 和 2。补登记后下一次心跳生效。

## 后续设计（未实现）

**同一盘号换盘。** Yama 为每个盘位持久化绑定版本，移除磁盘后也保留该版本。若 `(OniID=1, DiskIndex=0)` 从设备 A 换成设备 B，重新授权后绑定版本由 1 变为 2。Oni 拒绝仍携带版本 1 的初始化、写入和删除请求。原盘正常重启不改变绑定版本。

### 接入与初始化分开

普通加盘不触发格式化。初始化裸盘需要单独授权。

| 探测结果 | 处理 |
| --- | --- |
| 已有本集群的 Pain 格式，设备、盘位和绑定版本均匹配 | 打开原盘并恢复，重复接入沿用原绑定 |
| 已获准的新设备，未发现已有格式 | 进入待初始化状态，等待显式初始化 |
| 设备在用、含其他文件系统、属于其他集群、身份冲突或元数据损坏 | 拒绝上线并报告原因。禁止自动覆盖或重新初始化 |

初始化请求绑定 `ClusterID`、`OniID`、`DiskIndex`、绑定版本和探测到的稳定设备标识。Oni 独占设备后再次核对。若初始化成功但响应丢失，重试读取并验证已有超级块。**普通加盘、重启和心跳重放均不触发格式化。** 同一路径换成另一块盘时，旧盘标记缺失，新盘另行接入。

## 放置与寻址

沿用[文件存储与放置提案](file-storage-and-placement.md)的故障域规则。Yama 为 PG 的每个位置选择目标盘，按 Host 和 Rack 校验隔离。一个 Host 上的多个 Oni 或多块磁盘仍属于同一主机故障域。

```text
(PGID, epoch, ReplicaIndex) → (OniID, DiskIndex, 绑定版本)
OniID                      → endpoint
Oni 内的 DiskIndex         → 当前绑定版本和 Store
盘内的 ChunkID             → 长度、封存状态、数据区间、校验信息
```

Asura 按[对象 ID 提案](object-ids.md)分配完整的 24 字节 `ChunkID`。SDK 根据成员映射向目标 Oni 发送 `DiskIndex`、`ChunkID` 和版本信息。Oni 校验目标盘及版本，禁止自行改投另一块盘。同 PG 内换盘修复保留原 `ChunkID`，新副本就绪后更新成员映射和 `epoch`。

## 每块裸盘上的用户态文件系统

首版提供创建、追加、按偏移读取、查询、封存、删除和枚举。盘内以 `ChunkID` 为键，每个 Chunk 的数据只占用本盘的空间。首版可采用以下布局。

| 区域 | 用途 |
| --- | --- |
| 两份超级块 | 保存格式版本、`ClusterID`、`OniID`、`DiskIndex`、绑定版本、盘容量、检查点位置、代次和校验值 |
| 元数据检查点 | 保存 Chunk 索引、空闲空间位图和已纳入检查点的日志序号 |
| 元数据日志 | 按顺序提交空间分配、区间映射、有效长度、封存和删除，带校验及提交边界 |
| 数据区 | 按固定大小的块分配。连续的块合并为一个区间（extent），随追加按需扩展 |

**追加。** Oni 校验偏移和写权限，将新增数据和校验信息写入空闲空间。若要补写已提交的尾块，先复制到新块，保留旧数据。数据持久化后再持久化对应的元数据事务，最后向 SDK 确认该副本追加成功。多副本写入的整体确认仍由 SDK 协调。

**封存与删除。** 封存时持久化最终长度，后续拒绝追加。删除时先校验放置版本，持久化删除记录，等待在途读取结束再复用空间。回收旧尾块也遵守相同约束。

**恢复。** 新检查点完整落盘后才切换超级块。保留可恢复的检查点和配套日志，再回收旧日志。重启时选择最新有效的超级块和检查点，只重放已提交且校验通过的事务。遇到无法解释的损坏时隔离该盘。未封存的 Chunk 暂停追加，由 Asura 协调确认有效前缀和写权限，单盘长度不能代表整个副本组的提交进度。

## 与现有代码的衔接

以 Pain `cef62a9` 为基线，[节点注册和心跳](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/protocols/pain/proto/yama.proto#L24-L54)使用角色和地址识别节点，尚未携带独立的 `OniID` 和磁盘配置。[Bank](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/src/oni/bank.cc#L4-L42) 当前只打开一个 [Store](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/src/oni/store.h#L15-L33)。建议按 `DiskIndex` 管理多个 Store，保留目录和内存后端，新增裸盘后端。恢复已有副本要与[排他创建新 Chunk](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/src/oni/chunk.cc#L135-L159)分开。

当前 Yama 已持久化集群和节点身份、编号分配进度及分片放置。要支持重启后自动接入，Yama 还需持久化盘位准入及撤销记录、配置版本、绑定版本和在途操作。缺少这些记录时，保留原盘并等待核对，禁止从心跳自动重建授权。

[基线版本尚无节点凭据和管理员鉴权](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/docs/cn/deployment.md#L245)。要落实上述权限边界，Yama 和 Oni 需要验证调用方身份，按操作检查权限，默认拒绝未授权请求，参见 [OWASP 授权指南](https://cheatsheetseries.owasp.org/cheatsheets/Authorization_Cheat_Sheet.html#deny-by-default)。该设计假设 Oni 如实报告设备身份。若 Oni 本身不可信，仅凭它上报的标识无法证明实际写入了哪块物理盘。

## 优先验证的场景

- 用磁盘镜像模拟两块盘，向第一块持续追加时在线接入第二块，验证原有读写不受影响。
- 同一 `add-oni` 请求重试、Oni 重启或地址变更后，原 `OniID` 保持不变。两台 Oni 都可以使用 0 号盘，删除 0 号盘不影响 1 号盘。
- Yama 拒绝 `add-disk` 时，管理工具不向 Oni 发起探测或接入。Yama 登记后响应丢失时，重试沿用原盘号和绑定版本。
- 用 Oni 身份申请加盘，或将未知盘混入正常心跳，验证 Yama 不创建记录、不增加可调度容量，原有磁盘仍正常上报。
- 在探测后换盘、在移除后重放旧心跳，验证替换盘无法继承授权，原盘无法自动恢复上线。
- 模拟初始化响应丢失、设备路径变更和同路径换盘，验证重试不重写原盘、不重复纳管设备。
- 在尾块写入、日志提交和检查点切换各阶段模拟断电，验证已确认数据可读，空间不会被重复分配。
- 同一 PG 的副本迁到另一块盘后，旧版本的写入和删除请求均不能修改新副本。
