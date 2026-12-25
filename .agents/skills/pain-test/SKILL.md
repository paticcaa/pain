---
name: pain-test
description: 通过 z.py 运行 Pain 项目的全量或指定模块单元测试，检查测试日志与 XML 报告，区分通过、失败、跳过和禁用用例。用于单元测试执行、回归验证及测试失败排查。
---

# Pain 单元测试

## 入口与环境

先检查 `AGENTS.md`、Git 工作区状态、`./z.py show` 和模块的 `CMakeLists.txt`。按 [pain-build](../pain-build/SKILL.md) 准备工具链并保留 `CC`、`CXX`。在仓库根目录通过 `./z.py test`（别名 `./z.py t`）执行测试。

测试需要创建临时文件和监听本机端口。Asura 测试会启动本地模拟集群。单元测试无需事先部署 Pain、Docker 服务或 Jaeger。

## 执行范围

```bash
./z.py test
./z.py test test_pain_common
./z.py test test_pain_base test_asura
./z.py test --preset relwithdbg
./z.py test --preset cov
```

默认预设为 `debug+asan`。不指定目标时运行全部 CTest 单元测试和 Cargo 工作区测试。选用 `test_*` 名称，未知目标先查 `./z.py show`。

| 范围 | 测试目标 |
| --- | --- |
| 基础组件 | `test_pain_base` |
| 公共存储组件 | `test_pain_common` |
| C++ SDK 的 Controller、文件调用和错误传递 | `test_pain` |
| 集群成员、心跳和 Pool 放置 | `test_yama` |
| 元数据服务 | `test_asura` |
| 数据存储组件 | `test_oni` |
| 运维 CLI、独立 daemon 和 Web | `test_pctl` |

覆盖率使用 GCC 和 LCOV 2，报告位于 `build/cov/coverage.lcov`。需要筛选用例时可用 `GTEST_FILTER`，结束后按日志确认实际运行范围。

## 独立验证

按任务单独选择以下目标。需要安装时通过 `./z.py install` 准备。按顺序执行真实进程测试，避免与其他测试争用端口。详见[部署说明](../../../docs/cn/deployment.md)。

- `test_sdk` 在临时目录通过本地 vcpkg port 编译、安装 SDK，并运行独立 C++ 消费项目。
- `test_pctl_package` 先执行 `./z.py install management`，再在回环地址验证无核心时的控制台、daemon 安装与升级、移走 CLI 后的 Web 操作和单独更新 Rinne。
- `test_pctl_integration` 验证本机多集群和 SDK。先运行 `./z.py install` 和 `./z.py build pain_demo`。使用指定预设时，构建 demo 和执行集成测试的预设需一致。
- `test_pctl_network` 还需 Linux Docker 网桥与 Ubuntu 24.04 容器环境。远端只挂载 `pctl-daemon`，验证核心包下发、实例启停和日志读取。
- `test_pctl_browser` 需要 Playwright 和 Chromium。
- `test_pctl_monitoring` 需要 Docker Compose 和空闲的 4318、16686、9090 端口。
- `test_docs` 和 `test_docs_browser` 按[文档 CI](../../../.github/workflows/docs.yml) 准备依赖。

## 日志与结果

```bash
set -o pipefail
pain_test_log=$(mktemp /tmp/pain-test.XXXXXX.log)
./z.py test 2>&1 | tee "$pain_test_log"
```

等待命令退出，核对 CTest 和 Cargo 汇总。只读本次执行的目标，构建目录可能包含历史结果。

- CTest 汇总按目标计数，详细日志位于 `build/<preset>/Testing/Temporary/LastTest.log`。
- GoogleTest 每个目标生成 `build/<preset>/tests/<target>/test.xml`。逐个统计 `testcase`，有 `failure` 或 `error` 子节点的算失败，有 `skipped` 子节点或 `result="skipped"` 的算跳过，`status="notrun"` 的单列为未运行。其余实际完成的才算通过。
- Rust 按本次输出的 `test result` 统计通过、失败和忽略数。

Oni 在本地存储不支持属性操作时会跳过相关用例，另有显式禁用的 `TestMemStore.DISABLED_ConcurrentAccess`。按当次报告说明原因。基础组件的 death test 可能打印预期的断言信息。

## 排查与交付

- 配置和编译阶段失败时先按构建流程排查，说明哪些测试尚未执行。
- Asura 使用 `127.0.0.1:8200`、`8201`、`8202`。Oni 使用临时目录下固定的 `test_local_store` 子目录。同一模块避免并发运行。
- 断言失败或超时时先定位用例和日志。修复后通过 `./z.py test` 重跑相关模块，公共组件变化时扩大回归范围。
- 报告实际命令、预设、执行范围、退出状态、结果和日志位置。区分通过、失败、跳过、禁用和未运行。检查 Git 状态，保留用户已有改动。
