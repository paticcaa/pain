---
icon: edit
description: 连接已有集群，按路径打开 Stream。
---

# C++ 接入示例

用仓库里的 `pain_demo` 连接已有 Pool，按路径创建和打开 Stream。没有集群时请先完成[快速开始](../../quickstart.md)。

## 构建原生 SDK

按 [README](https://github.com/paticcaa/pain#system-requirements) 准备依赖，在源码仓库根目录运行以下命令。

```bash
./z.py build pain pain_demo
```

在自己的项目中通过 vcpkg 引入 `pain`，然后包含 `<pain/pain.h>`。当前 SDK 以[本地 overlay port](https://github.com/paticcaa/pain#software-development-kit-sdk) 形式提供。CMake 目标会传递 C++23、brpc、Protobuf 和链接所需的库。安装时包含生成的协议头文件。

```cmake
find_package(pain CONFIG REQUIRED)
target_link_libraries(client PRIVATE pain::pain)
```

`pain::pain` 公开依赖 `pain::base`，因此 `pain_demo` 只链接 `pain::pain` 就能使用日志和追踪。只需基础工具的应用可以单独链接 `pain::base`。两个目标都会启用 C++23 和 AVX2。用 `./z.py test test_sdk` 可以验证[独立消费项目](https://github.com/paticcaa/pain/tree/main/tests/sdk)。

## 可选的链路追踪

SDK 不会自动修改进程的 OpenTelemetry 配置。应用已有 TracerProvider 和传播器时，沿用原有配置即可。希望由 Pain 管理追踪时，在创建 span 或启动工作线程之前初始化一次，在所有请求、span 和工作线程结束后清理。

包含 `<pain/base/tracer.h>` 后即可使用 `pain::init_tracer` 和 `pain::cleanup_tracer`。下面的示例还用到了 `<pain/base/scope_exit.h>` 和 `<pain/base/plog.h>`，退出作用域时自动记录日志并清理追踪器。

<!-- pain_demo:tracing -->

默认通过 OTLP HTTP 发送到 `http://localhost:4318/v1/traces`。要更换地址，在初始化前设置 `FLAGS_pain_base_tracer_otlp_http_exporter_url`。不需要追踪时可以省略初始化和清理。

## 指定接入地址

在 Rinne 的 `dev` 详情页，点击地址旁的复制图标。

[![在 dev 下方复制 Yama 的接入地址 127.0.0.1:8201][address]][address]

[address]: ../../../images/rinne/cn/address.png

也可以在管理机运行下面的命令，第一行末尾就是接入地址。

```bash
pctl cluster show dev
```

```output
dev   running   127.0.0.1:8201
```

将命令中的地址换成你的接入地址。选择已就绪的 Pool 和一条新路径。若已完成[快速开始](../../quickstart.md#创建并重新打开-stream)，请加上 `--pain_demo_create=false`。

```bash
build/debug+asan/bin/pain_demo \
  --pain_demo_filesystem=127.0.0.1:8201 \
  --pain_demo_pool=streams \
  --pain_demo_path=/db/t042/wal
```

```output
opened streams /db/t042/wal file_id=00000001000000010000050000000001
```

无需先创建父目录。`file_id` 是 `FileStream::file_id()` 返回的 16 字节编号，以 32 位十六进制显示。重新打开同一文件沿用原编号，删除后重建同名文件会得到新编号。

示例只操作 Stream 的元数据。SDK 的 `Append` 和 `Read` 尚未实现，调用时会通过 `pain::Controller` 返回 `PAIN_ERR_UNIMPLEMENTED`。

### 解析对象 ID

`<pain/base/file_id.h>` 提供 [`pain::FileID`](api.md#fileid)，`<pain/base/chunk_id.h>` 提供 [`pain::ChunkID`](api.md#chunkid)。`to_string()` 分别生成 32 位和 48 位十六进制字符串。`as_bytes()` 返回原始编码的只读视图，使用视图期间请保持 ID 存活且不变。

解析外部输入时用 `from_str(text, &id)`，检查返回的 `pain::Status` 后再使用结果。`from_str_or_die(text)` 直接返回 ID，输入无效时会终止进程，仅适合已知有效的常量。

## 打开 Stream 的代码片段

`Pool::open` 的第二个参数是 [OpenOptions](api.md#openoptions)。传入 `{}` 只读打开已有路径，传入 `{.mode = pain::OpenMode::kAppend}` 打开已有路径用于追加。使用 `kCreate` 创建新路径时，如果路径已存在，调用会返回 `PAIN_ERR_ALREADY_EXISTS`。

只有 `kCreate` 可以指定 `redundancy` 和 `failure_domain`。当前版本会校验这两个选项，参数非法时返回 `PAIN_ERR_INVALID_ARGUMENT`。放置功能尚未接入，显式指定任一合法选项会返回 `PAIN_ERR_UNIMPLEMENTED`，不会创建文件。现在创建文件时请只指定 `mode`。

这个[示例](https://github.com/paticcaa/pain/blob/main/src/examples/pain_demo/demo.cc)依次获取 [FileSystem](api.md#filesystem)、[Pool](api.md#pool) 和 [FileStream](api.md#filestream)。每次成功后立即把返回的指针交给 `std::unique_ptr`，后续调用失败时前面的句柄也会自动释放。

<!-- pain_demo:open-stream -->
