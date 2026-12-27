---
illustration: sdk.svg
description: 了解接口调用顺序和错误处理。
---

# SDK 概览

用 Pain 的原生 C++ SDK 在指定 Pool 中按绝对路径创建或打开 Stream。

## 准备客户端

从 Pain 源码[构建 SDK 和示例程序](cpp/index.md)。`pain-core-linux-x86_64.tar.gz` 只用于部署集群。

按[快速开始](../quickstart.md)搭建本机集群，或向管理员获取 Yama 地址和 Pool 名称。客户端还需要能访问 Yama 返回的各个 Asura 地址。

## 调用顺序

<div class="flow" markdown="1">

1. [**连接 Yama** `FileSystem::create`](cpp/api.md#filesystemcreate)
2. [**打开 Pool** `open_pool`](cpp/api.md#filesystemopen_pool)
3. [**打开 Stream** `Pool::open`](cpp/api.md#poolopen)

</div>

如果 Pool 尚不存在，先调用 [create_pool](cpp/api.md#filesystemcreate_pool) 或用 [pctl 建池](../pools.md)。

检查 [Status](cpp/api.md#status) 的 `status.ok()`，成功后再使用输出参数。用 `std::unique_ptr` 管理句柄，离开作用域时自动释放。参数说明见 [C++ API 参考](cpp/api.md)。

## 错误处理

用 `status.error_code()` 判断失败原因，用 `status.error_str()` 记录诊断信息。成功码为 `0`。Pain 使用 `20000–29999`，常量定义在 [errno.proto](https://github.com/paticcaa/pain/blob/main/protocols/pain/proto/errno.proto)，例如 `pain::PAIN_ERR_NOT_FOUND`。RPC 和系统错误保留原码。遇到未知编号时仍按失败处理，并保留带符号的编号和消息。

| 场景 | 处理方式 |
| --- | --- |
| 打开 Pool 返回 `PAIN_ERR_NOT_FOUND` | 检查名称和集群。只有应用需要创建时才调用 `create_pool`。 |
| Pool 尚未就绪，返回 `PAIN_ERR_UNAVAILABLE` | 稍后再次调用 `open_pool`。 |
| 建池后等待就绪超过 60 秒，返回 `PAIN_ERR_TIMEOUT`（20012） | 放置方案已生成，稍后用 `open_pool` 检查结果。 |
| 单次 RPC 超时，如 `brpc::ERPCTIMEDOUT`（1008） | 操作可能已生效。先核实结果，避免重复写入。 |

使用多地址服务发现时，如果 Yama 副本在执行前明确拒绝请求，SDK 会尝试其他副本。执行期间发生切主或超时时，先查询操作结果再决定是否重试写入。

Asura 在执行前因 Leader 变化拒绝请求时，SDK 会刷新路由并有限次重试。其他业务错误直接返回。调用方不能仅凭 `PAIN_ERR_STALE` 重放请求，例如等待期间 Pool 被替换也会返回此码。

文件调用完成后，先检查 `pain::Controller::Failed()`。失败时用 `error_code()` 和 `ErrorText()` 获取原因。仅在成功后读取响应及附件。复用前调用 `Reset()` 清除结果和附件并恢复默认设置。
