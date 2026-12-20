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

在同一 Bazel 工作区中，给 C++ 目标添加依赖 `//src/pain:pain_core`，并包含 `<pain/pain.h>`。参见[示例构建目标](https://github.com/paticcaa/pain/blob/main/src/examples/pain_demo/BUILD)。公开接口用到生成的 Protobuf 头文件和 brpc 类型，仅复制 `include/pain` 无法完成集成。

## 指定接入地址

在管理机执行 `pctl --json cluster show dev`，读取 `data.endpoint`，或在 Rinne 集群详情中复制接入地址。将下面的地址换成实际值。使用尚未创建的路径和一个已就绪的 Pool。

```bash
bazel-bin/src/examples/pain_demo/pain_demo \
  --pain_demo_filesystem=127.0.0.1:8201 \
  --pain_demo_pool=streams \
  --pain_demo_path=/db/t042/wal
```

再次打开同一路径时添加 `--pain_demo_create=false`。无需先创建父目录。

## 打开 Stream 的代码片段

这个[示例](https://github.com/paticcaa/pain/blob/main/src/examples/pain_demo/demo.cc)依次获取 [FileSystem](api.md#filesystem)、[Pool](api.md#pool) 和 [FileStream](api.md#filestream)。每次成功后立即把返回的指针交给 `std::unique_ptr`，后续调用失败时前面的句柄也会自动释放。

<!-- pain_demo -->
