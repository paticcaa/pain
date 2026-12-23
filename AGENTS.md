# Agent 工作约定

## 代码设计

- 项目初期保持实现简单，只落实当前已确定的需求。后续能力等需求明确后再引入。
- 不做向后兼容。接口、配置或存储格式变更时，直接更新调用方、测试和文档，删除旧逻辑。历史数据转换留给未来独立的迁移工具，当前不实现迁移。
- 追求简洁、优雅的实现。先提炼通用规则，让常规情况和边界情况尽可能共用同一套逻辑。
- 禁止为特殊输入或单个测试用例添加补丁式分支。遇到特例时，先查明根因，再从数据模型、接口或通用逻辑上解决。
- C++ 和 Protobuf 遵循[代码与命名规范](docs/cn/contributing.md#代码与命名规范)，修改规范时同步[英文版本](docs/en/contributing.md#coding-and-naming-conventions)。
- 服务名统一使用 Yama、Asura 和 Oni。命令和 JSON 角色值使用小写，protobuf 枚举值使用大写。
- `pctl` 和 `sad` 的命令名、子命令名和长选项使用小写 kebab-case，缩写视为一个单词，例如 `add-oni`、`add-disk` 和 `--cluster-id`。命令分组用空格分隔，例如 `pctl cluster create`、`sad yama register-node`。
- 项目定义的 gflags 统一使用 `pain_<模块名>_<参数名>` 格式，例如 `pain_yama_heartbeat_timeout_ms`、`pain_asura_listen_address` 和 `pain_common_cluster_yama_address`。第三方依赖的参数保留原名。修改名称时同步更新启动参数、测试、脚本和文档。

## 项目技能

- 项目技能保存在 `.agents/skills/`，随仓库维护，不默认安装到用户全局技能目录。
- 新增项目技能的名称统一使用 `pain-` 前缀。
- 技能采用通用的 `SKILL.md` 格式，包含 `name`、`description` 元数据与执行说明；使用仓库相对路径，不依赖某个 agent 的专用工具或用户目录。
- 编译、构建验证或排查编译错误前，读取 [pain-build](.agents/skills/pain-build/SKILL.md)，通过 `./z.py` 执行构建。
- 运行单元测试、回归验证或排查测试失败前，读取 [pain-test](.agents/skills/pain-test/SKILL.md)，通过 `./z.py` 执行测试。
- 设计、开发、修改或评审 Rinne Web 控制台界面前，必须先读取 [pain-rinne-ui](.agents/skills/pain-rinne-ui/SKILL.md)，并遵循该技能引用的 Figma 设计规范。
- 使用 `pctl` 管理集群、进程或 Web 控制台时，参考 [pain-pctl](.agents/skills/pain-pctl/SKILL.md) 中的 JSON 接口、操作影响和验证流程。
- 不自动发现 `.agents/skills/` 的 agent 可直接读取上述文件，按其中流程执行。

## Git 工作树

- 创建 worktree 时，无论是否已有分支名，都要给工作树单独取一个能体现任务的简短名称（如 `cluster-bootstrap`），并确认名称已保存。
- 如果工具自动创建了未命名的工作树，在开始工作时就补上名称。

## Git 提交

- 每个 MR 只保留一笔完整提交。先把实现、测试和文档一起整理好，评审修改也整合回同一笔提交，避免逐次追加修补提交。
- 提交前阅读 [提交规范](docs/cn/contributing.md#提交规范)；[英文版本](docs/en/contributing.md#submission-standards) 保持同步。
- 提交信息使用英文 `type(scope): summary` 格式，具体类型、范围、正文及验证要求以贡献指南为准。
- 检查暂存差异，只提交当前任务相关改动；如实说明已执行的验证与未执行的检查。
