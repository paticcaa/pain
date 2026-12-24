# 贡献指南

感谢您对 Pain 项目的关注！我们非常欢迎社区贡献，并致力于为所有贡献者提供友好和包容的环境。

## 贡献前准备

在开始贡献之前，请确保您已经：

1. 阅读并理解了项目的 [README.md](https://github.com/paticcaa/pain/blob/main/README.md)
2. 按照说明配置好了开发环境
3. 熟悉项目的基本架构和代码风格

## 开发环境设置

请按照 [README.md](https://github.com/paticcaa/pain/blob/main/README.md) 中的详细说明配置您的开发环境，包括必要的依赖项和工具链。

## 代码与命名规范

Pain 的 C++ 类型、函数和接口命名参考 [Rust API 指南](https://rust-lang.github.io/api-guidelines/naming.html)。固定常量和枚举值采用 [Google C++ 的常量命名方式](https://google.github.io/styleguide/cppguide.html#Constant_Names)。

| 对象 | 写法 | 示例 |
| --- | --- | --- |
| 文件名、命名空间 | `snake_case` | `file_stream.cc`、`pain::oni` |
| 类、结构体、枚举类型、类型别名、类型参数 | `PascalCase` | `FileStream`、`ChunkState`、`ChunkPtr`、`T` |
| 函数和方法，不区分访问权限 | `snake_case` | `create_chunk()`、`query_and_seal()` |
| 参数、普通局部变量、公开的非静态数据成员 | `snake_case` | `partition_id`、`file_size` |
| 私有和受保护的非静态数据成员 | `_snake_case` | `_chunk_id`、`_store` |
| 可写的全局变量和类静态数据成员 | `g_snake_case` | `g_txn_store` |
| 函数内可写的静态变量 | `s_snake_case` | `s_instance` |
| 固定常量（包括局部常量）、枚举值 | `kPascalCase` | `kDefaultTimeoutMs`、`kBufferSize`、`ChunkState::kOpen` |
| 宏 | `UPPER_SNAKE_CASE` | `PLOG_ERROR` |

固定值优先用 `constexpr`，如 `constexpr int kRetryLimit = 3;`。随调用变化的只读结果仍用普通变量名，如 `const auto file_size = file->size();`。对于普通局部 `const`，clang-tidy 允许这两种写法，评审时根据值的含义判断。

### 接口命名

- 属性直接用 `chunk_id()` 读取，用 `set_chunk_id()` 修改。按键查找对象可以用 `get_chunk(id, ...)`。状态判断用 `is_ready()`、`has_value()` 等。数值的单位不明显时写进名称，如 `timeout_us`。
- 转换名称说明来源或代价。`from_str()` 从字符串构造对象，`as_bytes()` 借用现有数据，`to_string()` 创建新字符串，`into_inner()` 消耗原对象并移出内容。可失败的转换可用 `try_from()`。
- [Protobuf](https://protobuf.dev/programming-guides/style/) 的消息、服务、枚举类型和 RPC 用 `PascalCase`，字段用 `snake_case`，枚举值用 `UPPER_SNAKE_CASE`，新增的包级枚举值加类型前缀，如 `CHUNK_STATE_SEALED`。实现生成接口或第三方接口时保留原名，如 `OniServiceImpl::CreateChunk` 调用 `Bank::create_chunk`。

## 代码质量要求

以下编译、测试、格式化和 lint 要求针对源码改动；仅修改文档或说明型 skill 时，执行下文的文档检查。

### 1. 测试覆盖率

所有新功能和修改都必须包含相应的测试用例。在提交代码之前，请确保：

```bash
# 运行所有测试
./z.py t

# 确保所有测试通过
```

**重要**: 如果您的修改导致测试失败，请先修复测试问题再提交代码。

### 2. 代码格式化

格式以 [`.clang-format`](../../.clang-format) 为准。C++ 使用 4 个空格缩进，行宽为 120 列。Protobuf 使用 Google 风格和 4 个空格缩进。

```bash
# 自动格式化代码
./z.py f
```

### 3. 代码质量检查

运行 `./z.py lint` 时，脚本会准备所选预设的编译数据库和生成的协议头文件，再按 [`.clang-tidy`](../../.clang-tidy) 检查 `src/` 下除 `examples/` 外的 C++ 源码及其引用的项目头文件。评审时核对文件名和 Protobuf 命名。Rust 工作区单独使用 rustfmt 和 Clippy。

```bash
./z.py lint
./z.py lint pctl
```

需要在编辑器中使用 clangd 时，运行 `./tools/compile_commands.sh` 将默认预设的编译数据库链接到仓库根目录。

## 开发工具推荐

### IDE 配置

为了获得最佳的开发体验，我们推荐您：

1. **安装 clangd 插件**：如果您使用 VS Code 或其他支持 LSP 的 IDE，强烈建议安装 clangd 插件
2. **配置 clangd**：插件会自动提供代码补全、错误提示和格式化建议
3. **实时反馈**：IDE 会实时显示代码问题，帮助您及时发现和修复问题

### 推荐的开发工具

- **VS Code** + clangd 插件
- **CLion**（内置 clang-tidy 支持）
- **Vim/Neovim** + clangd 插件
- **Emacs** + clangd 插件

## 维护官方文档

[官方文档](https://paticcaa.github.io/pain/)面向用户，介绍产品、部署、操作和 SDK 接入。架构设计和贡献流程保留在仓库中。修改首页或阅读页时，先更新 [Figma 文档设计](https://www.figma.com/design/kQrZSWXDcE3epXUflh65nw?node-id=31-57)，再同步桌面与手机布局。网站与 Rinne 共用 Pain 标志，文档图标在 [icons.json](../../tools/docs/theme/icons.json) 中维护。

- 在 `docs/cn/` 和 `docs/en/` 同步维护指南。中文首页在 `docs/index.md`。在 `mkdocs.yml` 登记相同的页面路径。首页使用导航标题和各页的 `description`。带 `illustration` 的指南按顺序显示在顶部导航和搜索框下方，其余指南使用 `icon` 显示在代码示例旁。
- SDK 按语言组织。原生 C++ 对应 `sdk/cpp/`。C、Python 和 Rust 在有可用接口和示例后再加入官网。
- 直接在 `include/pain/*.h` 和 `include/pain/base/*_id.h` 的公开声明上方写英文 `///` 注释。每个重载都要用 `@param` 描述具名参数，非空返回值用 `@return`。注明句柄归属和调用条件。内部入口用独立的 `/// @internal` 标记，私有和已删除的方法自动排除。
- 更新注释后，在下方的 Python 环境运行 `python3 tools/docs/sdk.py`，补齐 [中文译文](../../tools/docs/sdk.zh_CN.po) 中的 `msgstr`。原文、参数或代码标识不匹配会导致构建失败。行为改动需要同步更新注释和测试，并通过评审确认语义。
- 追踪和打开文件的示例直接取自 [pain_demo](../../src/examples/pain_demo/demo.cc) 中成对的 `//! [tracing]` 和 `//! [open-stream]` 标记之间的代码。改动示例后，用 `./z.py install`、`./z.py build pain_demo`、`./z.py test test_pctl_integration` 依次验证。

在仓库根目录使用 Python 3.12 构建。仅构建网站时无需编译集群。`test_docs` 会重新构建并检查 API、翻译、链接和搜索结果。

```bash
python3 -m venv output/docs-env
source output/docs-env/bin/activate
python3 -m pip install -r tools/docs/requirements.txt
./z.py build docs
./z.py test test_docs
python3 -m http.server 8000 --bind 127.0.0.1 --directory output/docs
```

在另一个终端使用 Node.js 20 及以上版本和 Chrome 验证中英文交互。也可将 `DOCS_BROWSER_EXECUTABLE` 指向 Chromium。

```bash
npm install --prefix output/browser --no-audit --no-fund --ignore-scripts playwright@1.66.1
NODE_PATH="$PWD/output/browser/node_modules" DOCS_BROWSER_EXECUTABLE="$(command -v google-chrome)" ./z.py test test_docs_browser
```

[文档工作流](../../.github/workflows/docs.yml) 在 PR 中生成包含网站和截图的 `docs-preview`。合并到上游 `main` 后，文档检查通过才发布。仓库管理员需将 [Pages 发布源](https://docs.github.com/en/pages/getting-started-with-github-pages/configuring-a-publishing-source-for-your-github-pages-site)设为 **GitHub Actions**。

## 提交规范

### 提交信息格式

提交信息统一使用英文，格式如下。范围可省略，不兼容变更在冒号前加 `!`：

```text
<type>(<scope>): <summary>

<body, when needed>

<footer, when needed>
```

- 标题不超过 72 个字符；简短描述以小写动词原形说明具体改动，例如 `add`、`fix`、`remove`；末尾不加句号。
- 避免 `update code`、`fix bug` 等无法说明内容的标题。
- `scope` 使用小写模块或领域名称，例如 `asura`、`oni`、`yama`、`sad`、`pain`、`base`、`common`、`proto`、`agents`。跨模块且没有合适范围时省略，不使用 `all` 等无意义范围。
- 一次提交围绕一个可独立审查的目的；不混入无关格式化、重构、构建产物或日志。

| 类型 | 用途 |
| --- | --- |
| `feat` | 新增用户可见功能 |
| `fix` | 修复行为错误 |
| `perf` | 改善性能，不改变预期行为 |
| `refactor` | 调整代码结构，不新增功能或修复错误 |
| `docs` | 文档、`AGENTS.md` 或说明型 `SKILL.md` 的改动 |
| `style` | 不影响行为的格式调整 |
| `test` | 新增或修改测试 |
| `build` | 构建系统、依赖或构建脚本的改动，例如 CMake、vcpkg、`z.py` |
| `ci` | CI 工作流的改动 |
| `chore` | 不属于以上类型的维护工作 |
| `revert` | 撤销已有提交，在正文注明原提交哈希 |

按改动目的选择类型。例如修改测试以覆盖一个 bug 修复，整个提交使用 `fix`；只有测试发生变化时使用 `test`。

非显而易见的改动应在正文解释原因、结果和必要的取舍。需要正文时，与标题之间空一行。记录实际执行的验证命令与结果；未运行的检查说明原因，不把“编译通过”写成“测试通过”。简单文档改动可将验证结果放在 PR 描述或交付说明中。

不兼容变更使用 `<type>(<scope>)!: <summary>`，并在正文后的 `BREAKING CHANGE:` 段说明影响与迁移方式，包括 API、协议或存储格式的兼容性变化。关联 issue 时按实际情况使用 `Refs: #123` 或 `Closes: #123`。

示例：

```text
feat(oni): add file version lookup
fix(asura): reject duplicate namespace entries
build(deps): update spdk to 24.09.02
docs(agents): document the z.py build workflow
```

### 提交前检查

- 用 `git diff --cached` 确认暂存内容只包含本次任务的改动，用 `git diff --cached --check` 检查空白错误。
- 源码改动按上文要求完成相关验证；编译与测试通过 `./z.py` 执行，具体流程见 [pain-build](../../.agents/skills/pain-build/SKILL.md)。
- 仅修改文档或说明型 skill 时，检查内容、相对链接和格式，不要求运行无关的编译、测试或源码格式化。

### 代码审查

所有代码提交都需要通过代码审查。请确保：

1. 代码符合项目规范
2. 包含必要的测试用例
3. 通过所有质量检查
4. 提供清晰的提交说明

## 问题报告

如果您发现了 bug 或有功能建议，请：

1. 在 GitHub Issues 中搜索是否已有相关问题
2. 如果没有，请创建新的 issue
3. 提供详细的复现步骤和环境信息
4. 使用清晰的标题和描述

## 功能请求

对于新功能请求，请：

1. 详细描述功能需求和使用场景
2. 说明为什么需要此功能
3. 提供可能的实现思路（如果适用）
4. 讨论对现有功能的影响

## 社区行为准则

我们致力于维护一个友好、包容的开发社区。请：

- 尊重所有贡献者
- 使用建设性的语言进行讨论
- 欢迎新手贡献者
- 提供有建设性的反馈

## 获取帮助

如果您在贡献过程中遇到问题：

1. 查看项目文档
2. 搜索现有的 issues 和讨论
3. 在 GitHub Discussions 中提问
4. 联系项目维护者

## 致谢

再次感谢您对 Pain 项目的贡献！您的参与对项目的发展至关重要。

---

**注意**: 本指南会随着项目发展而更新。如果您发现指南中的任何问题或有改进建议，欢迎提出 issue 或 pull request。
