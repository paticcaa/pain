# Contributing Guidelines

Thank you for your interest in the Pain project! We warmly welcome community contributions and are committed to providing a friendly and inclusive environment for all contributors.

## Prerequisites

Before you begin contributing, please ensure that you have:

1. Read and understood the project's [README.md](https://github.com/paticcaa/pain/blob/main/README.md)
2. Configured your development environment according to the instructions
3. Familiarized yourself with the project's basic architecture and coding style

## Development Environment Setup

Please follow the detailed instructions in [README.md](https://github.com/paticcaa/pain/blob/main/README.md) to configure your development environment, including necessary dependencies and toolchains.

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

The project uses unified code formatting standards. Before submitting code, please run the following command to automatically format your code:

```bash
# Automatically format code
./z.py f
```

### 3. Code Quality Inspection

The project uses clang-tidy for code quality inspection. Please ensure your code passes all lint checks:

```bash
# Generate compilation database (lint checks depend on this file)
./tools/compile_commands.sh all

# Run lint checks
./z.py lint
```

If lint checks identify issues, the system will clearly indicate the problem location and type. We recommend that you:

- Carefully read the error messages
- Fix code issues according to the suggestions
- Re-run lint checks until they pass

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
- Use a lowercase module or area for the scope, such as `deva`, `manusya`, `asura`, `sad`, `pain`, `base`, `common`, `proto`, or `agents`. Omit the scope for changes without a useful single scope instead of using a meaningless value such as `all`.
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
| `build` | Change the build system, dependencies, or build scripts, such as Bazel or `z.py` |
| `ci` | Change CI workflows |
| `chore` | Perform maintenance not covered by another type |
| `revert` | Revert a previous commit; identify its hash in the body |

Choose the type by the purpose of the change. A bug fix with regression tests uses `fix`; a change limited to tests uses `test`.

For non-obvious changes, explain the reason, resulting behavior, and relevant tradeoffs in the body. Separate the body from the subject with a blank line. Record the validation commands actually run and their results, including reasons for skipped checks. Do not describe a successful build as passing tests. For simple documentation changes, validation may be recorded in the PR description or handoff message.

For breaking changes, use `<type>(<scope>)!: <summary>` and include a `BREAKING CHANGE:` footer describing the impact and migration steps, including API, protocol, or storage format compatibility changes. Use `Refs: #123` or `Closes: #123` when an issue association applies.

Examples:

```text
feat(manusya): add file version lookup
fix(deva): reject duplicate namespace entries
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
