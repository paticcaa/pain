---
icon: box
description: 了解 C++ SDK 的接入和调用顺序。
---

# SDK 概览

Pain 提供原生 C++ SDK。应用连接集群后，在指定的 Pool 中按绝对路径创建或打开 Stream。每个 Pool 有独立的路径空间。

## 准备客户端

`pain-core-linux-x86_64.tar.gz` 用于部署集群。开发 C++ 客户端时，请获取 Pain 源码，按 [C++ 接入示例](cpp/index.md)构建 SDK 和示例程序。

如果还没有集群，可以从[快速开始](../quickstart.md)搭建本机测试环境。接入已有集群时，请管理员提供 Yama 接入地址和 Pool 名称。客户端需要能访问返回的各个 Asura 地址。

## 调用顺序

1. 用 [FileSystem::create](cpp/api.md#filesystemcreate) 配置到 Yama 的连接。
2. 用 [open_pool](cpp/api.md#filesystemopen_pool) 打开已有 Pool。需要新建时，选用 [create_pool](cpp/api.md#filesystemcreate_pool) 或由管理员通过 [pctl 建池](../pools.md)。
3. 用 [Pool::open](cpp/api.md#poolopen) 创建或打开 Stream，例如 `/db/t042/wal`。
4. 用完后释放句柄。通过 `std::unique_ptr` 管理句柄时，离开作用域会自动释放它们。

每次调用返回 [Status](cpp/api.md#status) 时，先检查 `status.ok()`，成功后再使用输出参数。完整的接口签名和参数说明见 [C++ API 参考](cpp/api.md)。
