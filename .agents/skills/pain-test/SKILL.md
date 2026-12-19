---
name: pain-test
description: 通过 z.py 运行 Pain 项目的全量或指定模块单元测试，检查测试日志与 XML 报告，区分通过、失败、跳过和禁用用例。用于单元测试执行、回归验证及测试失败排查。
---

# Pain 单元测试

## 入口与环境

- 在 Pain 仓库根目录使用 `./z.py test`（别名 `./z.py t`），不要用直接执行 `bazel test` 或测试二进制替代项目入口。
- 先检查 `AGENTS.md`、Git 工作区状态、`z.py` 和目标对应的 BUILD 文件。测试名称以当前代码为准，不能只凭历史文档猜测。
- 工具链与构建配置由 `.bazelversion`、`.bazelrc` 和 README 决定；当前默认是 Debug。保留已有 `CC`、`CXX`，未设置时使用 PATH 中的 GCC；与已有构建保持一致可复用编译缓存。

```bash
export CC="${CC:-$(command -v gcc)}"
export CXX="${CXX:-$(command -v g++)}"
./z.py show
```

当前测试会创建本地文件，并由 deva 测试自行启动本机模拟集群，无需先部署 Pain、Docker 服务或 Jaeger。运行环境需允许写入临时目录和监听本地端口。

## 执行范围

用户要求跑通全部单元测试时执行：

```bash
./z.py test
```

当前由 Bazel 运行 `//pctl:test_pctl` 和 `//src/...` 中的全部 `cc_test`。Rust 工具链由 Bazel 下载。Bazel 设置 `--cache_test_results=no`，所以测试会实际重跑，同时仍可复用编译缓存。

当前模块入口如下；新增测试后核对 `BUILD` 与 `z.py show`，不要把这张表当成永久完整列表。

| 范围 | z.py 名称 | Bazel 测试目标（用于核对日志） |
| --- | --- | --- |
| 基础组件 | `test_pain_base` | `//src/base:test_pain_base` |
| 公共存储组件 | `test_pain_common` | `//src/common:test_pain_common` |
| 集群成员、心跳和 Pool 放置 | `test_asura` | `//src/asura:test_asura` |
| 元数据服务 | `test_deva` | `//src/deva:test_deva` |
| 数据存储组件 | `test_manusya` | `//src/manusya:test_manusya` |
| 运维 CLI 和 Web | `test_pctl` | `//pctl:test_pctl`（CLI、进程管理和 Web） |

运行指定模块或多个模块：

```bash
./z.py test test_pain_common
./z.py test test_pain_base test_deva
```

选择测试时使用 `test_*` 名称，不能用 `deva` 等可执行程序名称代替。遇到 `Unknown target` 时核对 `./z.py show`。

仅验证独立管理包时，先运行 `./z.py install pctl`，再运行 `./z.py test test_pctl_package`。它在临时目录和回环地址验证无核心时的控制台、静态资源和运行中替换程序。

其他真实进程测试需单独选择，先按 [pain-build](../pain-build/SKILL.md) 运行 `./z.py install`。它们使用临时目录和回环地址，按顺序运行，避免与 Deva 的固定测试端口冲突。详见[部署说明](../../../docs/cn/deployment.md)。

- `test_pctl_integration` 运行本机多集群和 SDK 回归，先执行 `./z.py build pain_demo`。
- `test_pctl_network` 还需要 Linux Docker 网桥与 Ubuntu 24.04 运行环境，从容器外核对默认内网地址和 SDK 接入。
- `test_pctl_browser` 需要 Playwright 和 Chromium。
- `test_pctl_monitoring` 需要 Docker Compose 和空闲的 4318、16686、9090 端口。

### 缓存和参数限制

缓存默认取 `PAIN_BAZEL_CACHE_DIR`，未设置时使用 `/mnt/bazel_cache`。需要指定缓存时，选项放在模块名称之前：

```bash
./z.py test --cache-dir=bazel-disk test_pain_common
```

当前 `z.py` 不透传任意 Bazel 或 GoogleTest 参数。不要追加 `--test_filter`、`--gtest_filter`、`--test_arg`、`-c opt` 等参数，也不要假定宿主环境中的 `GTEST_FILTER` 会传进 Bazel 测试环境。需要用例级筛选或其他构建模式时，先检查或在任务范围内补充入口支持，再实际验证筛选范围。

## 日志和结果判断

需要保存终端输出时，在 Bash 中保留管道的真实退出状态：

```bash
set -o pipefail
pain_test_log=$(mktemp /tmp/pain-test.XXXXXX.log)
printf 'Test log: %s\n' "$pain_test_log"
./z.py test 2>&1 | tee "$pain_test_log"
```

等待命令退出，核对最终 `Executed ... tests` 汇总和每个目标的状态。`Build completed successfully` 单独出现不代表测试通过。当前脚本使用 `--test_output=errors`，成功用例的详情需要从报告读取。

对应本次运行的每个目标，读取：

- `bazel-testlogs/pctl/{unit_test,cli_test,web/web_test}/test.log`：按 Rust 的 `test result` 统计通过、失败和忽略数。Bazel XML 只代表测试目标，不能据此统计 Rust 用例。
- `bazel-testlogs/src/<module>/<target>/test.log`：GoogleTest 输出、失败断言、跳过原因。
- `bazel-testlogs/src/<module>/<target>/test.xml`：逐用例的执行结果。

只统计本次实际执行目标的报告。`bazel-testlogs` 可能保留已删除目标的历史结果，不能递归汇总整个目录来计算本次用例数。

Bazel 汇总统计的是测试目标数，不是 GoogleTest 用例数。XML 根节点的 `tests` 还可能包含禁用用例，且根节点不一定有 `skipped` 属性。统计各 `testcase`：存在 `failure`/`error` 子节点的算失败，存在 `skipped` 子节点或 `result="skipped"` 的算跳过，`status="notrun"` 的单列为未运行；只有实际运行并完成且没有失败或跳过的才算通过。

当前 manusya 测试中，本地存储不支持属性操作时会跳过相关用例；另有显式禁用的 `TestMemStore.DISABLED_ConcurrentAccess`。按当次报告说明原因，不为了声称全绿而删除断言、隐藏跳过或启用禁用测试。

## 排查顺序

- Bazel 启动或编译阶段失败：尚未完成单元测试。`corrupt installation` 属于工具环境故障；确认报错路径是可重建的安装缓存后，只清理该损坏安装目录，让 `z.py` 重新解包，不需要为生成的安装缓存保留备份，也不必清空整个编译缓存。
- deva 启动失败：检查本机 `127.0.0.1:8200`、`8201`、`8202` 是否被占用。它使用固定端口，不要同时启动多份 deva 测试。
- manusya 文件操作异常：检查临时目录读写权限。当前 local store 测试使用临时目录下固定的 `test_local_store` 子目录，避免同时运行多份该测试。
- 断言失败或超时：先读本次目标的日志，定位失败用例，修复后通过 `z.py` 重跑相关模块；影响公共组件时按改动范围扩大回归验证。不要通过反复重跑掩盖不稳定测试。

基础组件中存在 death tests，预期的断言崩溃信息不应直接判定为失败。依赖版本提示、测试 size 过大的提示同样需要结合最终状态判断。

## 交付

说明实际命令、构建模式、执行范围、退出状态、测试目标和用例结果，以及日志位置。分别报告通过、失败、跳过、禁用或未运行；只跑了部分模块时不能宣称全量测试通过。检查 Git 状态，测试产物和临时日志不进入提交。
