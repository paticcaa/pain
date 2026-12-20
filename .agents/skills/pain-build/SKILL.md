---
name: pain-build
description: 通过 z.py 编译 Pain 分布式存储项目，检查全量或指定模块的构建结果并定位失败原因。用于 Pain 项目的编译、构建验证及编译报错排查。
---

# Pain 编译

## 项目约定

- 编译入口使用 `./z.py build`（别名 `./z.py b`）；不要用直接执行 `bazel build` 替代。
- 在包含 `z.py`、`MODULE.bazel` 和 `.bazelrc` 的 Pain 仓库根目录执行命令。
- 用户仅要求确认能否编译时，执行构建并报告结果；不要顺带格式化、安装或部署。
- Pain 项目专用 skill 的名称统一使用 `pain-` 前缀。

## 构建前确认

读取适用的 `AGENTS.md`，检查 `git status --short`，保留已有改动。以当前仓库的 `README.md`、`.bazelversion`、`.bazelrc`、`z.py` 和 CI 配置为准确认环境与参数。

当前配置使用 Bazel 8.8.2、C++23，构建和测试默认为 `dbg`，安装使用 `opt`，CI 使用 GCC 13。不要把这些版本当作永久要求，仓库更新后随之调整。检查 Bazel、Python 3 和编译器是否可用；系统依赖缺失时参考 README 的安装清单。

保留用户已设置的 `CC`、`CXX`；未设置时可使用 PATH 中的 GCC：

```bash
export CC="${CC:-$(command -v gcc)}"
export CXX="${CXX:-$(command -v g++)}"
```

## 执行编译

未指定模块时执行全量构建，Bazel 同时构建 `//src/...` 和 `//pctl:pctl`。会编译 C++ 测试程序，但不会运行测试。

```bash
./z.py build
```

指定模块时先用 `./z.py show` 确认当前支持的名称，再执行，例如：

```bash
./z.py show
./z.py build asura
./z.py build pctl
./z.py build rinne
```

`pctl` 内嵌 Web 控制台，`rinne` 可单独编译 Web 库。Bazel 通过 `rules_rust` 提供 Rust 工具链，`crate_universe` 读取 `pctl/Cargo.toml`、工作区成员和 `pctl/Cargo.lock`。首次构建需联网。修改依赖或包版本时用 Cargo 同步锁文件。`./z.py lint pctl` 需要本机 Rust 1.89+、Cargo、rustfmt 和 Clippy。

仅在任务需要时安装。`./z.py install pctl` 用 Bazel 的 `opt` 模式构建并原子替换 `output/bin/pctl`，不编译核心。`./z.py install core` 用同一模式安装核心，`./z.py install` 安装两者。需要 Linux x86_64 部署包时，安装核心后运行 `scripts/package_core.sh`，在 `output/` 获取 `pain-core-linux-x86_64.tar.gz` 和 `.sha256` 文件。发布流程见 [release.yml](../../../.github/workflows/release.yml)。

不要猜测模块名称，也不要传入原始 Bazel label。遇到 `Unknown target` 时先核对 `./z.py show`。

### 缓存与参数

缓存目录默认由 `PAIN_BAZEL_CACHE_DIR` 决定，未设置时为 `/mnt/bazel_cache`。尊重已有设置；需要改用工作区缓存时，可显式传入：

```bash
./z.py build --cache-dir=bazel-disk
./z.py build --cache-dir=bazel-disk asura
```

`--cache-dir` 必须放在模块名称之前。当前脚本使用 `argparse.REMAINDER` 接收模块名称，不支持任意 Bazel 参数透传；不要把 `--jobs`、`-c opt` 或 `--install_base` 等当作构建参数追加。`z.py config` 当前也未实现，不能据此声称已切换构建模式。

若任务确实需要脚本尚不支持的配置，先检查当前实现，在任务范围内补充入口支持或说明限制；仍以 `z.py` 为执行入口。

### 日志与结果

等待进程结束并检查退出码和构建日志。需要保存完整日志时，可使用以下方式保留真实退出状态：

```bash
set -o pipefail
pain_build_log=$(mktemp /tmp/pain-build.XXXXXX.log)
./z.py build 2>&1 | tee "$pain_build_log"
```

全量成功需要日志显示构建完成，且实际目标覆盖要求的范围。若检查可执行文件，按本次目标核对 `bazel-bin/src/` 和 `bazel-bin/pctl/pctl` 的产物，不能仅凭历史产物存在判断成功。

## 失败诊断

区分构建工具或依赖环境故障、源码编译错误和链接错误，定位第一个有意义的错误及关联日志。

若 Bazel 报 `corrupt installation`（如安装缓存中的 `A-server.jar` 缺失或被修改），应判定为构建工具环境故障，此时尚不能判断源码是否可编译。不要默认删除整个缓存或写死某台机器的临时安装路径；若采取修复或临时配置，保持 `z.py` 入口并明确记录调整，随后重新构建验证。遇到相同阻断且没有新的修复依据时，报告原因，不反复执行同一失败命令。

编译警告本身不等于构建失败；例如 googletest 声明版本与解析版本不同、第三方库弃用 API 或未使用变量，需要结合最终结果报告。

## 测试与交付

仅在用户要求测试或当前代码改动确实需要测试时，读取 [pain-test](../pain-test/SKILL.md)，通过 `./z.py test` 或 `./z.py test <名称>` 执行。仅完成构建时，明确测试程序只是编译通过，未运行测试。

结束时检查 Git 状态，简要说明实际执行的 `z.py` 命令、构建范围与模式、成功或失败、主要问题及日志位置。若通过临时环境调整才构建成功，说明默认环境的问题是否仍然存在；未验证的构建模式或测试结果不要宣称通过。
