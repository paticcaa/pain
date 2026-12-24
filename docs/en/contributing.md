# Contributing Guidelines

Thank you for your interest in the Pain project! We warmly welcome community contributions and are committed to providing a friendly and inclusive environment for all contributors.

## Prerequisites

Before you begin contributing, please ensure that you have:

1. Read and understood the project's [README.md](https://github.com/paticcaa/pain/blob/main/README.md)
2. Configured your development environment according to the instructions
3. Familiarized yourself with the project's basic architecture and coding style

## Development Environment Setup

Please follow the detailed instructions in [README.md](https://github.com/paticcaa/pain/blob/main/README.md) to configure your development environment, including necessary dependencies and toolchains.

## Coding and Naming Conventions

Pain draws on the [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/naming.html) for C++ types, functions, and interfaces. Fixed constants and enumerators follow [Google's C++ constant naming style](https://google.github.io/styleguide/cppguide.html#Constant_Names).

| Kind | Style | Examples |
| --- | --- | --- |
| Files and namespaces | `snake_case` | `file_stream.cc`, `pain::oni` |
| Classes, structs, enum types, type aliases, and type parameters | `PascalCase` | `FileStream`, `ChunkState`, `ChunkPtr`, `T` |
| Functions and methods at all access levels | `snake_case` | `create_chunk()`, `query_and_seal()` |
| Parameters, ordinary local variables, and public non-static data members | `snake_case` | `partition_id`, `file_size` |
| Private and protected non-static data members | `_snake_case` | `_chunk_id`, `_store` |
| Mutable globals and static data members | `g_snake_case` | `g_txn_store` |
| Mutable function-local statics | `s_snake_case` | `s_instance` |
| Fixed constants (including locals) and enumerators | `kPascalCase` | `kDefaultTimeoutMs`, `kBufferSize`, `ChunkState::kOpen` |
| Macros | `UPPER_SNAKE_CASE` | `PLOG_ERROR` |

Prefer `constexpr` for fixed values, as in `constexpr int kRetryLimit = 3;`. Read-only results that can vary between calls keep ordinary variable names, as in `const auto file_size = file->size();`. For plain local `const` variables, clang-tidy accepts both styles. Check which applies during review.

### API Naming

- Read a property with `chunk_id()` and update it with `set_chunk_id()`. A lookup by key can use `get_chunk(id, ...)`. Use predicates such as `is_ready()` and `has_value()`. Include units when the meaning of a number could be ambiguous, as in `timeout_us`.
- Name conversions to convey their source or cost. Use `from_str()` to construct from a string, `as_bytes()` to borrow a view, `to_string()` to create a new string, and `into_inner()` to consume a wrapper and move out its contents. A fallible conversion can use `try_from()`.
- In [Protobuf](https://protobuf.dev/programming-guides/style/), use `PascalCase` for messages, services, enum types, and RPCs. Use `snake_case` for fields and `UPPER_SNAKE_CASE` for enum values. Prefix new package-level enum values with the type name, as in `CHUNK_STATE_SEALED`. Preserve names when implementing generated or third-party interfaces. For example, `OniServiceImpl::CreateChunk` calls `Bank::create_chunk`.

## Code Quality Requirements

The compilation, testing, formatting, and lint requirements below apply to source changes. For documentation or instructional skill changes only, follow the documentation checks below.

### 1. Test Coverage

All new features and modifications must include corresponding test cases. Before submitting code, please ensure:

```bash
# Run all tests
./z.py t

# Ensure all tests pass
```

**Important**: If your modifications cause test failures, please fix the test issues before submitting the code.

### 2. Code Formatting

Follow [`.clang-format`](../../.clang-format). C++ uses four-space indentation and a 120-column limit. Protobuf uses Google style with four-space indentation.

```bash
# Automatically format code
./z.py f
```

### 3. Code Quality Inspection

The lint command prepares the compilation database and generated protocol
headers for the selected preset. It runs [clang-tidy](../../.clang-tidy) on C++
sources under `src/` (excluding `src/examples/`) and the project headers they
include. Check file and Protobuf names during review. Run rustfmt and Clippy
separately for the Rust workspace.

```bash
./z.py lint
./z.py lint pctl
```

For editors using clangd, run `./tools/compile_commands.sh` to link the
default preset's compilation database into the repository root.

## Development Tools Recommendations

### IDE Configuration

For the best development experience, we recommend:

1. **Install clangd plugin**: If you use VS Code or other IDEs that support LSP, we strongly recommend installing the clangd plugin
2. **Configure clangd**: The plugin will automatically provide code completion, error prompts, and formatting suggestions
3. **Real-time feedback**: The IDE will display code issues in real-time, helping you identify and fix problems promptly

### Recommended Development Tools

- **VS Code** + clangd plugin
- **CLion** (built-in clang-tidy support)
- **Vim/Neovim** + clangd plugin
- **Emacs** + clangd plugin

## Maintain the official documentation

The [official docs](https://paticcaa.github.io/pain/en/) cover the product, deployment, operation and SDK integration. Keep architecture notes and contribution instructions in the repository. For home or article layout changes, update the [Figma designs](https://www.figma.com/design/kQrZSWXDcE3epXUflh65nw?node-id=31-57) for desktop and mobile before implementation. The site shares the Pain logo with Rinne and keeps its own icons in [icons.json](../../tools/docs/theme/icons.json).

- Keep guides in `docs/cn/` and `docs/en/` in sync. The Chinese home page lives at `docs/index.md`. Register matching paths in `mkdocs.yml`. Home links use navigation titles and each page’s `description`. Guides with an `illustration` appear in the header and below the search box in navigation order. Other guides use an `icon` beside the code examples.
- Group SDK docs by language. Native C++ lives under `sdk/cpp/`. Add C, Python and Rust to the site when usable interfaces and examples are available.
- Write English `///` comments immediately above public declarations in `include/pain/*.h` and `include/pain/base/*_id.h`. Document named parameters with `@param` and non-void results with `@return` for each overload. Describe ownership and preconditions. Use a standalone `/// @internal` for internal entry points. The generator excludes private and deleted members.
- After changing comments, use the Python environment below to run `python3 tools/docs/sdk.py`. Fill in `msgstr` in the [Chinese catalog](../../tools/docs/sdk.zh_CN.po). Stale translations, mismatched parameters and changed code spans fail the build. For behavior changes, update comments and tests together and review the semantics.
- The examples come from the paired `//! [tracing]` and `//! [open-stream]` markers in [pain_demo](../../src/examples/pain_demo/demo.cc). Validate example changes with `./z.py install`, `./z.py build pain_demo` and `./z.py test test_pctl_integration` in that order.

Run the following from the repository root with Python 3.12. The site builds independently of the cluster. `test_docs` rebuilds the site and checks the reference, translations, links and search results.

```bash
python3 -m venv output/docs-env
source output/docs-env/bin/activate
python3 -m pip install -r tools/docs/requirements.txt
./z.py build docs
./z.py test test_docs
python3 -m http.server 8000 --bind 127.0.0.1 --directory output/docs
```

In a second shell, use Node.js 20 or later and Chrome to exercise both languages. You can also set `DOCS_BROWSER_EXECUTABLE` to a Chromium executable.

```bash
npm install --prefix output/browser --no-audit --no-fund --ignore-scripts playwright@1.66.1
NODE_PATH="$PWD/output/browser/node_modules" DOCS_BROWSER_EXECUTABLE="$(command -v google-chrome)" ./z.py test test_docs_browser
```

The [workflow](../../.github/workflows/docs.yml) attaches the site and screenshots to PR runs as `docs-preview`. After a merge into upstream `main`, it publishes the site once the documentation checks pass. A repository administrator needs to select **GitHub Actions** as the [Pages publishing source](https://docs.github.com/en/pages/getting-started-with-github-pages/configuring-a-publishing-source-for-your-github-pages-site).

## Submission Standards

### Commit Message Format

Write commit messages in English using the following format. The scope is optional; add `!` before the colon for breaking changes:

```text
<type>(<scope>): <summary>

<body, when needed>

<footer, when needed>
```

- Keep the subject within 72 characters. Start the summary with a lowercase imperative verb, such as `add`, `fix`, or `remove`, and omit the trailing period.
- Describe the actual change; avoid vague subjects such as `update code` or `fix bug`.
- Use a lowercase module or area for the scope, such as `asura`, `oni`, `yama`, `sad`, `pain`, `base`, `common`, `proto`, or `agents`. Omit the scope for changes without a useful single scope instead of using a meaningless value such as `all`.
- Keep each commit focused on one independently reviewable purpose. Exclude unrelated formatting, refactoring, build artifacts, and logs.

| Type | Purpose |
| --- | --- |
| `feat` | Add user-visible functionality |
| `fix` | Correct faulty behavior |
| `perf` | Improve performance without changing intended behavior |
| `refactor` | Restructure code without adding functionality or fixing behavior |
| `docs` | Change documentation, `AGENTS.md`, or instructional `SKILL.md` files |
| `style` | Adjust formatting without changing behavior |
| `test` | Add or change tests |
| `build` | Change the build system, dependencies, or build scripts, such as CMake, vcpkg or `z.py` |
| `ci` | Change CI workflows |
| `chore` | Perform maintenance not covered by another type |
| `revert` | Revert a previous commit; identify its hash in the body |

Choose the type by the purpose of the change. A bug fix with regression tests uses `fix`; a change limited to tests uses `test`.

For non-obvious changes, explain the reason, resulting behavior, and relevant tradeoffs in the body. Separate the body from the subject with a blank line. Record the validation commands actually run and their results, including reasons for skipped checks. Do not describe a successful build as passing tests. For simple documentation changes, validation may be recorded in the PR description or handoff message.

For breaking changes, use `<type>(<scope>)!: <summary>` and include a `BREAKING CHANGE:` footer describing the impact and migration steps, including API, protocol, or storage format compatibility changes. Use `Refs: #123` or `Closes: #123` when an issue association applies.

Examples:

```text
feat(oni): add file version lookup
fix(asura): reject duplicate namespace entries
build(deps): update spdk to 24.09.02
docs(agents): document the z.py build workflow
```

### Before Committing

- Inspect `git diff --cached` to confirm that staged changes belong to the current task, and run `git diff --cached --check` to check whitespace.
- For source changes, complete the relevant validation described above. Run builds and tests through `./z.py`; see [pain-build](../../.agents/skills/pain-build/SKILL.md) for the workflow.
- For changes limited to documentation or instructional skills, check content, relative links, and formatting. Unrelated compilation, tests, and source formatting are not required.

### Code Review

All code submissions require code review. Please ensure:

1. Code complies with project standards
2. Includes necessary test cases
3. Passes all quality checks
4. Provides clear submission descriptions

## Issue Reporting

If you discover bugs or have feature suggestions, please:

1. Search GitHub Issues to see if similar issues already exist
2. If none exist, create a new issue
3. Provide detailed reproduction steps and environment information
4. Use clear titles and descriptions

## Feature Requests

For new feature requests, please:

1. Describe the feature requirements and use cases in detail
2. Explain why this feature is needed
3. Provide possible implementation approaches (if applicable)
4. Discuss the impact on existing functionality

## Community Code of Conduct

We are committed to maintaining a friendly and inclusive development community. Please:

- Respect all contributors
- Use constructive language in discussions
- Welcome new contributors
- Provide constructive feedback

## Getting Help

If you encounter problems during the contribution process:

1. Review project documentation
2. Search existing issues and discussions
3. Ask questions in GitHub Discussions
4. Contact project maintainers

## Acknowledgments

Thank you again for your contribution to the Pain project! Your participation is crucial to the project's development.

---

**Note**: This guide will be updated as the project evolves. If you find any issues in the guide or have improvement suggestions, please feel free to create an issue or pull request.
