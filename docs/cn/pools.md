---
icon: cluster
description: 创建 Pool、检查状态并获取接入地址。
---

# 管理 Pool

每个 Pool 有独立的路径空间。同一路径在两个 Pool 中指向不同的 Stream。

![dev 集群中，streams 和 archive 两个 Pool 各有一条名为 /db/t042/wal 的 Stream](../images/pool-paths.svg)

## 选择或创建 Pool

先用 [Rinne](deployment.md#第一次部署) 或[命令行](quickstart.md#部署集群)部署 `dev`。已有 `streams` 时，直接[检查是否就绪](#检查是否就绪)。

### 在 Rinne 中创建

在 `dev` 的 **Pool** 页面点击 **创建 Pool**。名称填 `streams`，保留默认的 3 个副本。下方会显示 **12 个分片 · 36 个副本**，核对后点击 **创建 Pool**。

提交后，弹窗立即关闭，列表中会显示 `streams` **创建中**。收到分片信息后，列表会显示已选出 Leader 的分片数。所有分片就绪后，状态变为 **已就绪**。如果请求失败，可在列表中查看原因，点击 **修改后重试** 重新编辑上次提交的配置。

[![在 dev 上创建 streams，3 个 Asura 在线，每个分片 3 个副本][pool]][pool]

[pool]: ../images/rinne/cn/pool.png

### 在命令行创建

```bash
pctl pool create streams --cluster dev
```

```output
streams   1   ready=true   partitions=12   replicas=3
```

默认配置需要 3 个在线的 Asura。只有 1 个 Asura 时，可以用 `pctl pool create scratch --cluster dev --replicas 1` 创建测试池。单副本无法容忍实例故障。

## 检查是否就绪

找到 `streams` 这一行。**已就绪** 表示客户端可以接入。点击右侧 **查看分片**，每个分片应有一个 Leader。

[![streams 行显示已就绪，右侧有查看分片按钮][pools]][pools]

[pools]: ../images/rinne/cn/pools.png

<details markdown="1">
<summary>查看 12 个分片的副本和 Leader 截图</summary>

[![分片分布窗口中，12 个分片各有 3 个副本，其中一个标记为 Leader][partitions]][partitions]

[partitions]: ../images/rinne/cn/partitions.png

</details>

在终端执行 `pool show`。本次第 1 个分片的 Leader 是 `127.0.0.1:8001`，`ACTIVE` 为 `3`。选主后地址可能变化。

```bash
pctl pool show streams --cluster dev
```

```output-table
streams   1   ready=true   partitions=12   replicas=3
ID       RANGE                    LEADER                  ACTIVE   PEERS
1 [−∞, /3)                 127.0.0.1:8001          3        ["127.0.0.1:8001","127.0.0.1:8002","127.0.0.1:8003"]
```

<details markdown="1">
<summary>创建超时或一直未就绪</summary>

1. 先用 `pctl pool list --cluster dev` 查看已有 Pool。用相同名称和配置重试会复用它。更改副本数或分界键后用同名重试会产生冲突。
2. 用 `pctl cluster show dev` 检查 Asura 进程和心跳。确认 Yama Leader 能探测各 Asura 并下发缺失的副本。用 `pctl --json pool show streams --cluster dev` 检查 `data.partitions`，对比 `peers` 和 `active_peers`，查找缺少 `leader` 的分片。
3. 查看缺少心跳的实例日志，例如 `pctl instance logs asura-1 --cluster dev --tail 80`。恢复后重新查询，等 `data.ready` 变为 `true`。

</details>

## 交给客户端使用

点击 `dev` 下方地址旁的复制图标。这里交给 SDK 的是 Yama 地址 `127.0.0.1:8201` 和 Pool 名 `streams`。

[![dev 集群名下方的 127.0.0.1:8201 和复制接入地址图标][address]][address]

[address]: ../images/rinne/cn/address.png

脚本可读取 `pctl --json cluster show dev` 的 `data.endpoint`。客户端还需能访问各个 Asura 地址。回环地址只适用于本机客户端。

按 [C++ 接入示例](sdk/cpp/index.md)打开已有 Pool。也可直接在应用中调用 [FileSystem::create_pool](sdk/cpp/api.md#filesystemcreate_pool) 建池。

**重启后沿用原有编号。** Pool 编号在集群内唯一，每个 Pool 的分片号都从 1 开始。排查 Raft 组时需要同时核对集群号、Pool 号和分片号。Yama 重启后需等待新的心跳与 Leader 报告。目录丢失时请恢复原数据，详见[部署与运维](deployment.md)。
