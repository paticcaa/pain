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

## 错误处理

用 `status.error_code()` 判断失败原因，用 `status.error_str()` 记录诊断信息。成功码为 `0`。Pain 使用 `20000–29999`，常量定义在 [errno.proto](https://github.com/paticcaa/pain/blob/main/protocols/pain/proto/errno.proto)，例如 `pain::PAIN_ERR_NOT_FOUND`。RPC 和系统错误保留原码。遇到未知编号时仍按失败处理，并保留带符号的编号和消息。

| 场景 | 处理方式 |
| --- | --- |
| 打开 Pool 返回 `PAIN_ERR_NOT_FOUND` | 检查名称和集群。只有应用需要创建时才调用 `create_pool`。 |
| Pool 尚未就绪，返回 `PAIN_ERR_UNAVAILABLE` | 稍后再次调用 `open_pool`。 |
| 建池后等待就绪超过 60 秒，返回 `PAIN_ERR_TIMEOUT`（20012） | 放置方案已生成，稍后用 `open_pool` 检查结果。 |
| 单次 RPC 超时，如 `brpc::ERPCTIMEDOUT`（1008） | 操作可能已生效。先核实结果，避免重复写入。 |

Asura 在执行前因 Leader 变化拒绝请求时，SDK 会刷新路由并有限次重试。其他业务错误直接返回。调用方不能仅凭 `PAIN_ERR_STALE` 重放请求，例如等待期间 Pool 被替换也会返回此码。

文件调用完成后，先检查 `pain::Controller::Failed()`。失败时用 `error_code()` 和 `ErrorText()` 获取原因。仅在成功后读取响应及附件。复用前调用 `Reset()` 清除结果和附件并恢复默认设置。
