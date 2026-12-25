---
name: pain-build
description: 通过 z.py 编译 Pain 分布式存储项目，检查全量或指定模块的构建结果并定位失败原因。用于 Pain 项目的编译、构建验证及编译报错排查。
---

# Pain 编译

## 入口和环境

- 先读适用的 `AGENTS.md`，检查 `git status --short`，保留已有改动。在包含 `z.py` 和 `CMakePresets.json` 的仓库根目录使用 `./z.py build`（别名 `./z.py b`）。
- 用户仅要求确认能否编译时，执行构建并报告结果。不要顺带格式化、安装或部署。
- 以 [README](../../../README.md)、[预设](../../../CMakePresets.json)、[CI 安装清单](../../../.github/scripts/install-deps.sh) 和 `./z.py show` 为准核对工具与目标。

Linux x86-64 需支持 AVX2。使用 Python 3、C++23 和 Cargo，保留已有的 `CC`、`CXX`。首次构建 C++ 时，脚本优先使用已有的 `VCPKG_ROOT`，未设置时复用 `~/vcpkg`，该目录不存在时自动克隆官方仓库。多个项目可以共用同一份完整仓库，依赖版本由 `vcpkg.json` 的 baseline 固定。脚本也会下载缺少的 CMake 或 Ninja。首次构建和更新依赖需要网络。保持 `vcpkg-configuration.json` 的附加仓库映射和版本基线。

## 执行构建

```bash
./z.py show
./z.py build
./z.py build asura
./z.py build pain pain_demo
./z.py build --preset relwithdbg pain-binary
./z.py build pctl pctl-daemon
./z.py build rinne
```

- 全量构建包含核心、SDK、C++ 测试、硬件示例和 Rust 工作区。构建测试程序不会运行测试。硬件示例只编译，NVMe 示例可能写入设备或重置存储区。
- `pain-binary` 包含 Yama、Asura、Oni 和 sad，`pain-sdk` 构建 SDK 及其库。单独构建服务或测试时，新目录默认跳过硬件依赖。
- `pctl`、`pctl-daemon` 和 `rinne` 是三个独立的可执行文件。只编译 CLI 和 daemon 无需 Node.js 或 npm。Cargo 使用 `pctl/Cargo.lock` 和 `--locked`。`rinne` 内嵌前端静态资源，构建需要 Node.js 和 npm，建议使用 Node.js 20 或更高版本。首次构建或依赖变化时自动按 `pctl/web/package-lock.json` 安装依赖。仅构建管理包时无需准备 vcpkg。
- 默认预设为 `debug+asan`，还支持 `debug`、`cov` 和 `relwithdbg`。C++ 程序输出到 `build/<preset>/bin/`。Cargo 对应 `pctl/target/debug/` 或 `pctl/target/release/`，ASan 只用于 C/C++。
- `./z.py config --clean --preset debug` 重新生成指定预设的 CMake 缓存。`--hardware` 启用硬件示例，`-DNAME=VALUE` 设置 CMake 缓存变量。使用 `./tools/compile_commands.sh` 生成编译数据库。
- 需要单独指定 vcpkg 二进制缓存时用 `./z.py build --cache-dir build/cache asura`。资源有限时设置 `CMAKE_BUILD_PARALLEL_LEVEL` 和 `VCPKG_MAX_CONCURRENCY`。

## 安装和验证

仅在任务需要时执行 `./z.py install`。默认用 `relwithdbg` 安装核心，用 Cargo release 安装管理程序，目录为 `output/bin`。`./z.py install core` 只安装核心，`./z.py install management` 安装完整管理包。可用 `./z.py install pctl`、`./z.py install rinne` 或 `./z.py install pctl-daemon` 单独原子替换对应文件。设置 `DESTDIR` 可指定其他安装根目录。

生成 Linux x86-64 部署包前，先安装核心，再运行 `scripts/package_core.sh`。核对 `output/pain-core-linux-x86_64.tar.gz` 及其 `.sha256`。发布流程见 [release.yml](../../../.github/workflows/release.yml)。

## 排查与交付

需要日志时保留实际退出状态。

```bash
set -o pipefail
pain_build_log=$(mktemp /tmp/pain-build.XXXXXX.log)
./z.py build 2>&1 | tee "$pain_build_log"
```

- 遇到未知目标，检查 `./z.py show` 及对应模块的 `CMakeLists.txt`。
- 区分依赖下载、工具链、源码编译和链接失败。先定位第一个有效错误，vcpkg 故障按输出路径查看 `buildtrees` 日志。保留可用缓存。修复后通过同一入口重新验证。
- 等待命令结束，按本次日志核对实际构建的目标。已有产物不能单独证明这次构建成功。分别说明执行命令、预设、结果、日志位置和临时环境调整。
- 需要测试时，先读 [pain-test](../pain-test/SKILL.md)，再使用 `./z.py test`。结束时检查 Git 状态，说明哪些检查尚未执行。
