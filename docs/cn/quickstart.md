---
icon: play
description: 在本机启动集群，创建第一条 Stream。
---

# 快速开始

在一台 Linux 主机上用 pctl 部署名为 `dev` 的测试集群，创建 `streams` 池，然后用 C++ SDK 创建并重新打开一条 Stream。

## 准备环境

使用支持 AVX2 的 x86-64 主机。按 [README](../../README.md#system-requirements) 安装构建依赖，进入仓库根目录。首次构建需要联网获取工具链和依赖。以下命令在同一个终端执行。

```bash
./z.py install
./z.py build pain_demo
export PATH="$PWD/output/bin:$PATH"
pctl version
```

`install` 生成优化过的管理程序和核心服务。`pain_demo` 使用当前工作树的 SDK，单独构建。想接入已有集群，可直接看 [C++ 接入示例](sdk/cpp/index.md)。

## 部署集群

下面的命令把集群限制在本机回环地址。选择未使用的集群名。如果已有名为 `dev` 的集群，请换一个名字并同步替换后续命令中的 `dev`。

```bash
pctl cluster create dev --machine 127.0.0.1
pctl cluster deploy dev
pctl --json cluster show dev
```

`create` 保存配置，`deploy` 启动一个 Yama、三个 Asura 和一个 Oni。等 `data.state` 为 `running`、`data.initialized` 为 `true`，记下 `data.endpoint`。新集群没有 Pool。

## 创建 Pool

```bash
pctl pool create streams --cluster dev
pctl --json pool show streams --cluster dev
```

等 `data.ready` 为 `true` 再接入应用。如果一直未就绪，按[管理 Pool](pools.md)中的步骤检查。

## 创建并重新打开 Stream

```bash
PCTL_CLUSTER=dev bash scripts/test_pain_demo.sh --pain_demo_pool streams --pain_demo_path /db/t042/wal
PCTL_CLUSTER=dev bash scripts/test_pain_demo.sh --pain_demo_pool streams --pain_demo_path /db/t042/wal --pain_demo_create=false
```

两次输出都应包含 `opened streams /db/t042/wal`。第一条命令要求路径尚不存在，第二条只打开已有路径。

## 停止测试集群

Yama 重启后会从磁盘恢复 Pool 路由。默认的 Oni 内存存储在停机后会丢失数据。删除集群会清除配置和数据，确认不再需要后再执行以下命令。

```bash
pctl cluster stop dev --confirm dev
```

如需查看日志、管理机器或通过 Rinne 控制台操作，请继续阅读[部署与运维](deployment.md)。
