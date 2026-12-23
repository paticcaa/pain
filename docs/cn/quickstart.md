---
illustration: quickstart.svg
description: 启动本地集群，创建数据流。
---

# 快速开始

在本机用 pctl 部署测试集群，再用 C++ SDK 创建并重新打开一条 Stream。

<div class="flow" markdown="1">

1. [**部署集群** `dev`](#部署集群)
2. [**创建 Pool** `streams`](#创建-pool)
3. [**打开 Stream** `/db/t042/wal`](#创建并重新打开-stream)

</div>

## 准备环境

在支持 AVX2 的 Linux x86-64 主机上安装[构建依赖](../../README.md#system-requirements)，进入仓库根目录。请在同一终端执行命令，首次构建需要联网。

```bash
./z.py install
./z.py build pain_demo
export PATH="$PWD/output/bin:$PATH"
pctl version
```

```output
  "core": {
    "management_api": 7,
    "version": "0.2.0"
  },
  "core_error": null,
```

`core_error` 为 `null` 就可以继续。以下输出来自一次本机部署，版本号、端口和文件编号可能不同。想用浏览器部署，可看 [Rinne 操作截图](deployment.md#第一次部署)。

## 部署集群

只监听本机。如果已有 `dev`，请在所有命令中换用新名称。

```bash
pctl cluster create dev --machine 127.0.0.1
pctl cluster deploy dev
```

```output
dev   draft   127.0.0.1:8201
dev   running   127.0.0.1:8201
Cluster 1   initialized=true   pools=0
```

`draft` 表示配置已保存。看到 `running` 和 `initialized=true` 后，记下接入地址。本次是 `127.0.0.1:8201`。

```bash
pctl cluster list
```

```output-table
CLUSTER                  STATE          RUNNING      YAMA
dev                      running        5/5          127.0.0.1:8201
```

`5/5` 表示 1 个 Yama、3 个 Asura 和 1 个 Oni 都在运行。

## 创建 Pool

```bash
pctl pool create streams --cluster dev
```

```output
streams   1   ready=true   partitions=12   replicas=3
```

`ready=true` 后就能打开 Stream。若创建超时，先[检查 Pool 和分片](pools.md#检查是否就绪)。

<details markdown="1">
<summary>在 Rinne 对照这次运行的结果</summary>

在[控制台](deployment.md#第一次部署)打开已有的 `dev`。上方有 5 个进程，下方的 `streams` 已就绪。

[![dev 运行中，5 个进程都已启动，streams 已就绪，12 个分片各有 3 个副本][ready]][ready]

[ready]: ../images/rinne/cn/ready.png

</details>

## 创建并重新打开 Stream

先创建一条新路径。如果路径已存在，直接执行下一条只读命令。

```bash
PCTL_CLUSTER=dev \
  bash scripts/test_pain_demo.sh \
  --pain_demo_pool=streams \
  --pain_demo_path=/db/t042/wal
```

```output
PAIN_YAMA_ADDRESS: 127.0.0.1:8201
PAIN_ONI_ADDRESS: 127.0.0.1:8101
opened streams /db/t042/wal file_id=00000001000000010000050000000001
```

加上 `--pain_demo_create=false`，重新打开同一路径。

```bash
PCTL_CLUSTER=dev \
  bash scripts/test_pain_demo.sh \
  --pain_demo_pool=streams \
  --pain_demo_path=/db/t042/wal \
  --pain_demo_create=false
```

```output
opened streams /db/t042/wal file_id=00000001000000010000050000000001
```

对比两次 `opened` 行。`file_id` 相同，说明打开的是同一条 Stream。接入代码见 [C++ 示例](sdk/cpp/index.md)。

## 停止测试集群

**默认的 Oni 在停机时会丢失内存数据。** 还要继续试用时请保留集群运行。Yama 重启后会从磁盘恢复 Pool 路由。

```bash
pctl cluster stop dev --confirm dev
```

```output
dev   stopped   127.0.0.1:8201
```
