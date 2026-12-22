---
icon: cluster
description: 创建 Pool、检查状态并获取接入地址。
---

# 管理 Pool

每个 Pool 有独立的路径空间。同一路径在两个 Pool 中指向不同的 Stream。

![dev 集群中，streams 和 archive 两个 Pool 各有一条名为 /db/t042/wal 的 Stream](../images/pool-paths.svg)

## 选择或创建 Pool

先按[快速开始](quickstart.md)启动集群。以下命令使用集群 `dev`。如果已经有可用的 Pool，直接查询它即可。

```bash
pctl --json cluster show dev
pctl --json pool list --cluster dev
```

确认集群的 `data.initialized` 为 `true`。新集群的 Pool 列表为空。在 Rinne 的集群详情页点击 **创建 Pool**，输入 `streams`，也可以在命令行执行以下命令。

```bash
pctl pool create streams --cluster dev
pctl --json pool show streams --cluster dev
```

默认配置需要至少三个在线的 Asura 实例。只有一个 Asura 的测试环境可以使用 `pctl pool create scratch --cluster dev --replicas 1`。单副本无法容忍实例故障。

## 检查是否就绪

池状态显示 **已就绪** 或 `pool show` 返回的 `data.ready` 为 `true` 时，即可使用。超时后先查询现有 Pool。用相同名称和配置重试会复用它，更改副本数或分界键后用同名重试会产生冲突。

尚未就绪时，按以下顺序检查。

1. 用 `pctl cluster show dev` 确认 Asura 实例正在运行，心跳在线。
2. 在 Rinne 点击 **查看分片**，或查看 `data.partitions`。逐项比较 `peers` 和 `active_peers`，检查 `leader` 是否为空。
3. 对缺少心跳的实例查看日志，例如 `pctl instance logs asura-1 --cluster dev --tail 80`。恢复实例后重新查询 Pool。

## 交给客户端使用

从 Rinne 复制 **接入地址**，或读取 `pctl --json cluster show dev` 的 `data.endpoint`。把这个地址和 Pool 名称交给应用。客户端还需要能访问各个 Asura 地址。回环地址只适用于本机客户端。

按 [C++ 接入示例](sdk/cpp/index.md)打开已有 Pool。也可直接在应用中调用 [FileSystem::create_pool](sdk/cpp/api.md#filesystemcreate_pool) 建池。

**重启后沿用原有编号。** Pool 编号在集群内唯一，每个 Pool 的分片号都从 1 开始。排查 Raft 组时需要同时核对集群号、Pool 号和分片号。Yama 重启后需等待新的心跳与 Leader 报告。目录丢失时请恢复原数据，详见[部署与运维](deployment.md)。
