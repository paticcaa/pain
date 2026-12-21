# Pain 错误码提案

> **草案**　沿用现有 `Status`。用 `0` 表示成功，`20000–29999` 作为 Pain 专属错误号段。以下编号尚未生效。

## 返回约定

**错误码表示大类，message 说明具体原因。** SDK 和服务端共用同一套编号。继续用 [`Status`](../include/pain/status.h) 的 `ok()` 判断成败、`error_code()` 读取编号、`error_str()` 读取消息。RPC 通过 Controller 传递错误，移除 Pain 自定义的 [`Header`](../protocols/pain/proto/common.proto)。响应体只承载成功时的业务数据。

例如，以下失败都返回 `PAIN_ERR_NOT_FOUND`，调用方已经知道自己执行了什么操作。

| 操作 | 错误码 | message 示例 |
| --- | --- | --- |
| 打开 Pool | 20001 | `Pool 'db' does not exist` |
| 打开 File | 20001 | `Path '/wal' does not exist in pool 'db'` |
| 读取 Chunk | 20001 | `Chunk 'c42' not found on Oni 'cs-3'` |

Pain 可以根据业务上下文将底层存储错误归类，例如磁盘空间不足时返回 `PAIN_ERR_RESOURCE_EXHAUSTED`，在消息中说明 `Failed to write chunk 'c42' (errno=28, No space left on device)`。调用方根据操作和错误码处理失败，不解析消息文本。

## RPC 只通过 Controller 返回错误

服务端成功时直接填写业务结果。失败时通过 [`brpc::Controller`](https://brpc.apache.org/zh/docs/client/error-code/) 同时设置错误码和消息，例如 `cntl->SetFailed(status.error_code(), "%s", status.error_cstr())`。[brpc 标准协议](https://github.com/apache/brpc/blob/master/src/brpc/policy/baidu_rpc_protocol.cpp) 将两者带回客户端。

RPC 完成后，客户端仅在 `!cntl.Failed()` 时读取响应体和附件。失败时直接返回 `Status(cntl.ErrorCode(), cntl.ErrorText())`。**号段用于区分错误来源。** `20000–29999` 内的编号表示 Pain 业务错误，号段外的 RPC 框架和系统错误保留原码及消息。

`Failed()` 也包含业务失败，不能一律清空路由或重试。路径不存在时直接返回。若目标节点在执行前因 Leader 变更拒绝请求，可刷新路由后重试。

文件读写使用的 [`pain::Controller`](../include/pain/controller.h) 也需要保存完整的 `Status`，通过 `Failed()`、`error_code()` 和 `ErrorText()` 暴露最终结果。`Reset()` 清除旧错误。

### RPC 超时与业务超时

以 [`FileSystem::create_pool`](https://github.com/paticcaa/pain/blob/cef62a9eaceadc041f8d2f8e72aa2f7913e04cec/src/pain/file_system.cc) 为例，建池请求和后续查询各有 RPC 时限，SDK 还有独立的 Pool 就绪等待时限。

| 谁判定超时 | 场景 | 返回值 |
| --- | --- | --- |
| RPC 框架 | 某次 `CreatePool` 或 `GetPool` 调用超时 | 保留 Controller 原码，例如 `brpc::ERPCTIMEDOUT`（1008） |
| Pain SDK 或服务端 | 建池已受理，各次查询均成功，但直到等待期限届满，Pool 仍未就绪 | `PAIN_ERR_TIMEOUT`（20012） |

单次 RPC 超时不能说明服务端操作是否已经生效。追加写遇到 RPC 超时时，先核实写入结果，避免重复追加。

## 首批通用码

现有 [`errno.proto`](../protocols/pain/proto/errno.proto) 的 `1001–1006` 与 [brpc 错误码](https://raw.githubusercontent.com/apache/brpc/master/src/brpc/errno.proto) 重叠，[braft](https://raw.githubusercontent.com/baidu/braft/master/src/braft/errno.proto) 也使用了 `10001–10016`。建议保留 Pain 原有六个错误名称，依次迁到 `20001–20006`，再补充七个常用类别。所有模块共用一个号段。

| 编号 | 协议符号 | 含义与典型场景 |
| --- | --- | --- |
| 0 | `PAIN_ERR_OK` | 操作成功 |
| 20001 | `PAIN_ERR_NOT_FOUND` | 请求的对象不存在，如 Pool、路径或 Chunk |
| 20002 | `PAIN_ERR_INVALID_ARGUMENT` | 参数不合法，如路径格式错误、副本数为零 |
| 20003 | `PAIN_ERR_INTERNAL` | 系统内部状态异常，如路径索引指向缺失的文件记录 |
| 20004 | `PAIN_ERR_UNAVAILABLE` | 服务暂不可用，如正在选主、Pool 尚未就绪、暂时没有可写 PG |
| 20005 | `PAIN_ERR_UNIMPLEMENTED` | 当前版本尚未实现所请求的能力 |
| 20006 | `PAIN_ERR_UNKNOWN` | 操作失败，现有信息不足以判断错误类别 |
| 20007 | `PAIN_ERR_ALREADY_EXISTS` | 创建时已有同名对象，如路径已存在、同名 Pool 配置冲突 |
| 20008 | `PAIN_ERR_PERMISSION_DENIED` | 调用方无权执行操作，如未获准入的节点上报心跳 |
| 20009 | `PAIN_ERR_RESOURCE_EXHAUSTED` | 可分配资源耗尽，如磁盘已满、分片 ID 耗尽 |
| 20010 | `PAIN_ERR_FAILED_PRECONDITION` | 请求合法，但当前条件不允许执行，如故障域不足、向已封存的 Chunk 追加 |
| 20011 | `PAIN_ERR_STALE` | 请求依赖的身份、版本或路由过期，如 Leader 已切换、PG 成员版本失效 |
| 20012 | `PAIN_ERR_TIMEOUT` | Pain 业务操作超过自身时限，如等待 Pool 就绪超时 |
| 20013 | `PAIN_ERR_IO_ERROR` | 数据读写或校验失败 |

## 后续如何扩展

1. **先复用。** 只有同一操作需要调用方分别处理两类失败，而现有错误码无法区分时，才增加新码。对象名称、参数值、预期值和实际值写进 `message`。
2. **统一分配。** 以 `protocols/pain/proto/errno.proto` 为唯一编号表。使用 `PAIN_ERR_*` 命名，显式指定下一个可用编号，不按模块划分子段。下一项从 `20014` 开始。
3. **保持稳定。** 切换到新号段后，已发布的编号含义固定，废弃后也不复用。客户端遇到号段内尚未识别的新码，按失败处理并保留原始编号和消息。
4. **保持号段独立。** Pain 业务码独占 `20000–29999`。升级 RPC 依赖时核对号段冲突。

## 切换注意事项

新客户端会忽略旧服务端写在响应体里的错误，可能误判为成功。因此服务端和客户端需同步切换。删除 `header` 后保留原字段编号，其他业务字段不重新编号。

同步调整 SDK 路由刷新、心跳的集群身份检查及 `sad`、`pctl` 的错误处理。命令行 JSON 仍可从 `Status` 生成 `header.status` 和 `header.message`。
