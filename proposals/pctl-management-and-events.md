# pctl 守护进程、管理数据库与控制面事件

管理员在 Rinne 或 CLI 中批量准备机器，为它们分配角色，再部署集群。每台目标机运行一个 `pctl-daemon`，同一管理端的多个集群可以复用它。只用远程机器时，管理机可以不运行 daemon。

| 进度 | 范围 |
| --- | --- |
| 已实现 | [机器登记与进程互斥](#一台机器一个-daemon)、[批量准备](#第一步如何准备机器)、[三个独立程序和统一的节点接口](#进程和数据流)、准备时按需升级远程 daemon、[管理数据库](#管理库的数据模型)、[操作持久化](#操作和外部副作用)、[事件查询](#通过-pctl-和-rinne-查询事件)、[本机 OTLP 接收与 Rinne 拉取](#事件怎样到达数据库)、[Yama 心跳变化检测与发送](#哪些变化产生事件)和[Rinne 事件历史](#字段和-web-展示)。当前用法见[部署指南](../docs/cn/deployment.md#管理-daemon) |
| 待实现 | [核心与管控分开发布](#版本管理与发布策略)和[独立发起机器升级](#已登记机器如何升级-daemon) |

事件管道的目标是让管理员能查到两次轮询之间的状态变化。例如 `asura-2` 一度心跳超时，随后恢复。即使这期间没有打开浏览器，也希望能从 CLI 和 Rinne 查到相同的两条记录。事件允许丢失，诊断依靠服务日志，当前状态向 Yama 和各机 daemon 核实，操作结果单独保存。

## 一台机器一个 daemon

每台机器固定一个普通 Linux 部署账号，安装无需 root。管理机也可以部署 Pain。勾选「使用本机」后，本机和远端通过相同的节点接口执行安装、启停、改参和日志读取。下文的 Agent 指远程机器上的 `pctl-daemon`。

例如 `dev` 和 `test` 都在 `node02` 上运行 `oni-1`，分别监听 8102 和 8103。它们共用 daemon，按 `deployment_id` 在 `nodes/` 下隔离程序、数据和日志。停止或删除 `dev` 时，`test` 和 daemon 继续运行。daemon 不参与存储 I/O，也不自动重启退出的 Pain 实例。

| 标识 | 谁保存 | 生命周期 |
| --- | --- | --- |
| `manager_id` | 管理机的 `$PCTL_HOME/catalog-id.json` 和各目标机的登记记录。`catalog.catalog_id` 必须与此值一致 | 标识管理目录，更换 Web 地址或重启管理程序时保留 |
| `machine_id` | 目标机首次登记时生成 UUID，管理端保存对应关系 | 重启、升级或加入同一管理端的其他集群时复用 |
| `deployment_id` | 管理端创建集群配置时分配 UUID，目标机据此定位部署目录 | 编辑、扩容和重启时保留，复制或同名重建时重新分配 |

管理端将[准备结果](../pctl/src/machine.rs)保存在[管理库的 `machines` 表](../pctl/src/catalog/machines.rs)。每台机器只登记一个服务 IPv4 地址，并固定部署方式和 daemon 端口。另一张网卡返回同一个 `machine_id` 时，管理端拒绝重复登记，提示使用原地址。删除最后一个集群也保留登记。

### 目标机如何防止重复安装和启动

- **停机后核对归属。** [机器登记](../pctl/src/host.rs)保存在部署账号的 `~/deployment/pain/machine/owner.json`，包含机器 ID、管理端 ID、工作目录和监听地址。主目录取自系统账号记录，原账号修改 `HOME` 或 `PCTL_HOME` 仍会核对同一份登记。自动安装的 Agent 使用 `~/deployment/pain/machine/agent/`，换端口不会另建安装目录。机器之间不得共享或复制登记。
- **运行时跨账号互斥。** daemon 独占绑定 [Linux 抽象 Unix 域套接字](https://man7.org/linux/man-pages/man7/unix.7.html) `@pain.pctl.daemon`。`@` 表示开头的空字节。该套接字只用于互斥，进程退出时释放。范围是一个 [Linux 网络命名空间](https://man7.org/linux/man-pages/man7/network_namespaces.7.html)，共享宿主网络的容器也会竞争同一个名字。停机后依赖原部署账号核对归属，不支持换账号接管。

[启动流程](../pctl/src/service.rs)先核对工作目录、设置和已有进程，匹配的健康进程直接复用。新进程在[绑定互斥套接字和 TCP 监听地址](../pctl/daemon/src/server.rs)后，锁定登记目录、复核身份并原子写入首次登记，再对外提供服务。绑定失败保留原进程和登记。管理端从健康检查中核对两个 ID，节点操作也携带这两个 ID。身份不符时拒绝操作，避免地址复用后操作落到另一台机器。

## 第一步如何准备机器

Rinne 的[创建集群向导](../pctl/web/assets/deployment.js)先准备机器，全部就绪后才进入角色配置。准备会启动 daemon，必要时通过免密 SSH 安装或升级远程 Agent。此步不分配集群号，不启动 Yama、Asura 或 Oni。

### 批量输入与预览

在「远程机器列表」中粘贴内网 IPv4 地址或主机名，用换行、逗号或空格分隔。默认端口为 8080，显式端口覆盖默认值。勾选「使用本机」可把管理机加入部署。

| Rinne 输入 | 展开结果 |
| --- | --- |
| `10.0.0.12-14` | 按顺序加入末段 12、13、14，共三台 |
| `node[01-03]:8181` | `node01` 至 `node03`，保留前导零，均用 8181 端口 |
| `node07, 10.0.0.25:8081` | 两台，分别使用默认端口和 8081 |

[预览](../pctl/web/assets/machines.js)调用管理端的 `POST /api/v1/machines/preview`，与 CLI 共用[范围解析](../pctl/src/machine_list.rs)。预览不查 DNS、不连接目标机。相同主机和端口只保留首次出现的位置，部署方式或端口冲突时提示修改。含本机和已有机器最多 96 台。模板按预览顺序分配角色，扩容保留已有机器的位置。

CLI 可用 `pctl machine prepare` 单独准备机器。`--machine` 可重复，无端口表示本机，远程地址和范围须带端口。为避免 Shell 展开方括号，范围表达式加引号。

```bash
pctl --json machine prepare --machine 10.0.0.11 --machine '10.0.0.12-14:8080' --machine 'node[01-03]:8181'
```

### 「准备机器并继续」

1. 管理端解析整批主机名，固定本次使用的 IPv4 地址，检查网络、重复地址、预留端口和已有登记。多个名称指向同一地址时，先修正清单。
2. 选中本机时启动或复用本机 daemon。对远程目标并发执行[探测和检查](../pctl/src/agent.rs)，按输入顺序核对结果。升级需要确认。
3. 逐机保存准备结果，包括尚未分配角色的机器。Rinne 可筛选异常，在[浮窗](../pctl/web/snow/MachineIssue.svelte)中查看原因和原始错误，重试失败项时保留成功项。CLI 部分失败时返回非零退出码，`error.machines` 中保留各机结果和可选的 `issue`。
4. 返回上一步保留结果，放弃向导也保留已启动的 daemon。创建、编辑或复制草稿时仍会准备目标机。部署、启动和扩容前再次核对。

| 远程检查结果 | 处理方式 |
| --- | --- |
| 健康、机器 ID 与归属匹配、构建相同 | 直接复用 |
| 连接被拒绝 | 通过免密 SSH 核对固定目录和登记。首次安装只下发 `pctl-daemon`，已停止的同构建 Agent 从原目录启动 |
| 构建不同，归属和自动安装目录可核实 | 进入[升级确认](#已登记机器如何升级-daemon)，确认并通过健康检查后继续 |
| 其他服务占用端口、身份不明、地址或原目录冲突 | 保留原进程和文件。已有登记时核对原地址、端口和部署账号。仅首次安装可另选空闲端口 |

**后续扩展。** 整机检查和内核参数调整留在机器准备阶段另行设计。修改前需列出当前值、目标值、受影响集群、重启要求和恢复方法，确认后执行并回读验证。

## 进程和数据流

```text
浏览器 ──HTTP──▶ rinne ─┐
                        ├─ pctl-control（进程内）──HTTP──▶ 各机 pctl-daemon ──▶ 本机 Pain 进程
终端或脚本 ────▶ pctl ──┘
```

### 三个独立的可执行文件

[管控工作区](../pctl/Cargo.toml)提供三个程序，`./z.py install management` 将它们装到同一个 `bin/` 目录。只有构建 `rinne` 需要 [Node.js 和 npm](../pctl/web/build.rs)。

| 程序 | 部署位置 | 职责 |
| --- | --- | --- |
| [`pctl`](../pctl/cli/src/main.rs) | 管理机 | CLI、JSON 输出、管理本机 daemon 和 Web 服务 |
| [`rinne`](../pctl/web/src/main.rs) | 管理机 | 提供控制台页面和 HTTP 管理 API，后台拉取节点事件并清理过期记录 |
| [`pctl-daemon`](../pctl/daemon/src/main.rs) | 各目标机 | 执行本机操作，接收本机 OTLP 事件，供 Rinne 按批拉取 |

### daemon 和 Web 独立启停

[`pctl web start`](../pctl/src/web.rs) 启动同目录的 `rinne`。`pctl daemon start` 单独启动[本机 daemon](../pctl/src/daemon.rs)。两者各有设置、锁、PID 和日志。关闭浏览器不影响采集。停止 Rinne 后暂停拉取和定期清理，CLI 仍可管理集群和读写管理库。停止某台机器的 daemon 会中断该机的管理操作，已运行的 Pain 进程继续工作。

本机 daemon 默认监听回环地址上的空闲端口，Pain 服务使用机器清单中的地址。仅部署远程节点时，管理机保留管理目录和 `manager_id` 即可，准备远端不会自动启动管理机 daemon。

### Web 和 CLI 共用管理逻辑

[Rinne 的 HTTP 处理器](../pctl/web/src/api.rs)和 CLI 直接调用 [`pctl-control`](../pctl/src/management.rs)，共用校验、确认、执行和错误处理。两者通过[同一 HTTP 客户端](../pctl/src/node.rs)访问本机或远程 daemon。浏览器只访问 Rinne，节点请求无需经由管理机 daemon 转发。

Rinne 限制并发管理任务数，将阻塞操作交给 `spawn_blocking` 执行。浏览器断开连接后，已开始的任务继续执行。

`manager_id` 和 `machine_id` 用来核对归属。当前接口未提供身份认证，仅在受信管理网中使用。远程节点无需反向连接管理机，也不持有管理库凭据。

## 版本管理与发布策略

**`pctl` 跟随管控系统发布，`sad` 跟随 Pain 核心发布。** 当前三个管控程序已共用 [Cargo 工作区版本](../pctl/Cargo.toml)，可单独构建和安装。[发布流程](../.github/workflows/release.yml)目前只上传核心部署包和校验文件。下表的标签、管控发布清单和按发布线选择产物属于后续方案。

| 发布线 | 版本来源 | 拟用标签示例 | 发布内容 |
| --- | --- | --- | --- |
| Pain 核心 | [`src/pain-core.json`](../src/pain-core.json) 的 `version` | `core-v1.2.0` | [核心部署包](../scripts/package_core.sh)含 `pain-core.json`、`yama`、`asura`、`oni` 和 `sad` |
| Pain 管控 | `pctl/Cargo.toml` 的 `workspace.package.version` | `control-v0.8.0` | `pctl`、`rinne`、`pctl-daemon` 和 `pain-control.json` |

两条发布线各自递增版本。发布流程按标签前缀选择产物，核对标签与版本来源，只上传对应文件和 SHA-256 校验值。版本不符时终止发布。集群部署只接受核心包。

### 管控发布与单个程序升级

每次管控发布按平台生成一份 `pain-control.json`，记录整包发布版本、支持的 `management_api`，以及每个程序的构建版本和文件 SHA-256。首次发布构建三个程序。之后只重建受影响的程序，共享代码变更时包括使用它的所有程序。其余文件从同平台上次发布中原样复用，核对摘要并保留原构建信息。

例如 `control-v0.8.1` 只修复 Rinne 页面。清单中 `rinne` 来自 0.8.1，`pctl` 和 `pctl-daemon` 沿用 0.8.0 的文件。等进行中的管理操作完成，执行 `pctl web stop`，校验并替换 `rinne`，再执行 `pctl web start`。daemon 摘要未变，远端无需上传或重启。只改 CLI 时只替换 `pctl`。

[`pctl --json version`](../pctl/cli/src/main.rs)、[Web 版本接口](../pctl/web/src/api.rs)和 [daemon 健康接口](../pctl/daemon/src/server.rs)报告各自实际运行文件的版本和摘要。上例中 CLI 仍报告 0.8.0，Web 报告 0.8.1。共享接口或存储格式发生不兼容变更时，配套更新所有受影响的程序。

### 核心与管控如何配套

[核心适配层](../pctl/src/core.rs)通过 `management_api` 校验核心包。每个管控版本只支持一个值，核心启动参数、`sad` 命令或输出发生不兼容变更时递增该值。它独立于两条发布线的版本号和 CLI JSON 的 `api_version`。

首次部署锁定核心包，后续操作使用该部署 `bin/` 下配套的 `sad`，扩容沿用同一份[核心程序副本](../pctl/src/package.rs)。更换默认核心包或更新管控程序不会改变已有集群的核心版本。

拟在管控升级前用目标包支持的 `management_api` 核对受影响集群已锁定的值。冲突时列出集群、所需值和支持值，阻止单独升级并提示配套更新。不保留旧接口。核心升级和历史数据迁移另行设计。

## 已登记机器如何升级 daemon

升级以机器为单位。例如 `dev` 和 `test` 共用 `node02`，只需切换一次 daemon。重启期间两个集群在该机的管理操作短暂不可用，事件可能丢失。保留机器登记、监听地址和部署目录，Yama、Asura、Oni 的进程、程序和数据不动。

### 当前支持的升级路径

- **远程 Agent。** 准备机器、保存草稿、部署、启动或扩容时，管理端将同目录的 `pctl-daemon` 与目标机上的程序按 SHA-256 比较。运行中的 Agent 使用健康接口报告的构建，已停机时通过 SSH 核对安装文件。同版本不同摘要也须[确认升级](../docs/cn/deployment.md#升级远程-pctl-daemon)。只有归属和自动安装目录均能核实的机器才可替换。
- **管理机上的 daemon。** 直接运行管理包内的 `pctl-daemon`。更新该文件后，用 `pctl daemon stop` 和 `pctl daemon start` 重启已运行的本机 daemon。纯远程部署无需借此启动管理机 daemon。

[升级流程](../pctl/src/agent.rs)按原请求、管理端、升级清单和构建生成确认值。CLI 收到 `confirmation_required` 且 `error.impact.kind` 为 `upgrade_agents` 时，先核对 `error.impact.agents` 和目标构建，再给原命令追加 `--confirm` 和 `error.confirm` 的值。Rinne 在[确认窗口](../pctl/web/assets/forms.js)展示影响范围。清单或构建变化后须重新确认。

远程安装目录下的 `backups/upgrade-*/` 保留旧程序和 `settings.json`。切换失败时尝试恢复该机原程序、配置和启停状态，保留其他机器已经完成的升级。`machine prepare` 在逐机结果中返回 `backup` 路径。准备成功要求 daemon 已启动并通过健康检查。

### 选择机器和确认影响

**以下为拟议接口。** 目标是允许直接升级已登记的机器，包括尚未分配给集群的机器。无需借助部署或启停集群触发升级。

```bash
pctl --json machine list
pctl --json machine upgrade node01 node02
pctl --json machine upgrade --all
pctl --json daemon upgrade
```

- Rinne 和 `machine list` 展示部署方式、在线状态、当前与目标构建、关联集群。只读查询使用健康接口，无法核实时显示未知，不发起 SSH 或重启。
- `machine upgrade` 按主机名或 IP 匹配已登记的远程机器，按 `machine_id` 去重。`--all` 包含全部已登记的远程 Agent。管理机 daemon 由 `daemon upgrade` 单独升级。
- 复用准备时的确认流程。按机器列出当前和目标版本、摘要、是否重启以及所有受影响的集群。跳过相同构建。确认后重新核对机器身份、启停状态和清单。无法验证归属时保留原进程和文件。
- 单独升级保留原启停状态。已停止的 daemon 只替换和校验文件，下一次准备机器时再启动。本机升级也要在切换前保留旧程序，目标构建与运行副本分开存放。

### 逐机执行和恢复

1. **复查。** 按 `machine_id` 加锁，与所有关联集群的部署、扩容、启停和改参互斥。冲突时报告机器忙和涉及的集群。锁定目标机目录，核对登记、进程和原构建。远程机器通过固定部署账号免密 SSH 执行，本机省去 SSH。
2. **暂存。** 在原目录暂存新文件，核对确认过的摘要，验证它能读取本机配置。备份旧程序和设置。这些步骤失败时保持旧进程运行。
3. **切换。** 只停止已核实的 daemon，原子替换程序。对原先运行的 daemon，在同一把目录锁下按原设置重启，核验健康、机器 ID、管理端 ID 和新构建。
4. **恢复。** 切换失败时恢复备份和原启停状态，分别报告升级和恢复结果。恢复失败时保留备份并给出路径和原始错误。SSH 中断或超时后先核实实际状态，无法核实时标为未知，禁止盲目重装或回滚。

批量执行限制并发，逐机返回进度、实际构建、结果和备份路径。重试只重新检查失败或未知的机器。每个关联部署各记一条结果事件。未加入集群的机器直接返回结果，无需创建部署。

## 哪些数据进库

[管理数据库](../docs/cn/deployment.md#管理数据库)已接入 CLI 和 Rinne。每个 `PCTL_HOME` 对应一个库，默认 SQLite，可选 MySQL 或 PostgreSQL。首版每个库只由一台管理机使用。[操作和步骤](../pctl/src/catalog/operations.rs)保存在管理库中，可独立查询。[事件历史](../pctl/src/catalog/events.rs)也保存在管理库中。pctl 在查询集群状态时记录进程健康变化，Yama 主动检测成员心跳超时与恢复。

管理操作先提交结果，再尝试追加带 `operation_id` 的事件摘要。操作开始时记录 `begin`，结束后一次提交各步的 `step` 和最终的 `finish`。运行中的步骤从操作详情读取。事件写入失败或历史过期不改变操作结果。

| 数据 | 负责方 | 保存和读取方式 |
| --- | --- | --- |
| 已准备的机器、集群号分配进度、配置、机器顺序、实例端口、模板和参数覆盖 | pctl 管理库 | Rinne 和 CLI 读写同一份数据。各机 daemon 只接收已提交的配置版本 |
| 部署包、已选核心版本 | pctl 管理库和管理机 | 库内保存包摘要、版本和引用关系。程序文件留在本机，分发前核对内容 |
| 部署、扩容、启停等操作及步骤 | pctl 管理库 | 先保存操作和目标，再执行。详情直接查操作记录 |
| 成员、心跳、Pool、分片、Leader、登记盘号 | Yama | 通过 `sad` 查询。查询失败时标为未知，不从事件推断 |
| 实际进程、运行参数、日志 | 实例所在机器 | 由目标机的 daemon 核验和读取。保留 `pid.json`、服务日志和 `stdout.log` |
| 控制面事件、管理操作摘要 | pctl 管理库 | 按部署查询，按接收时间清理。摘要可引用操作 ID，详细步骤独立保存 |

Web 监听设置和数据库连接配置留在管理机。机器归属、daemon 设置和程序目录仍随目标机保存。`yama.servers` 和 Prometheus 的 `targets.json` 从已提交的配置生成。Yama 的目录、Asura 的 Raft 数据和 Oni 的副本继续由各服务维护。

## 管理库的数据模型

沿用 [Cluster](../pctl/src/model.rs) 的两个编号。`cluster_id` 是进入 Pain 对象 ID 的非零 32 位集群号。`deployment_id` 是 pctl 创建的 UUID，也是管理表的关联键和各机部署目录的标识。编辑、扩容和重启保留两者，复制配置与同名重建都分配新值。

[管理库 schema 3](../pctl/src/catalog/schema.sql) 共十张表，保存管理配置、操作、步骤和事件。机器可先于集群存在。机器在各集群的顺序、实例、操作和事件按 `deployment_id` 隔离，步骤跟随操作。实例名如 `asura-2` 只在部署内有意义。

| 表 | 主要字段 | 约束和用途 |
| --- | --- | --- |
| `catalog` | `slot, catalog_id, schema_version, last_cluster_id` | 主键 `slot` 固定为 1。`catalog_id` 必须与管理目录的 `manager_id` 一致，避免误连空库后重新编号 |
| `packages` | `sha256, name, version, management_api` | 只记录核心部署包。压缩包摘要为主键，同内容只导入一次 |
| `templates` | `name, roles_json, flags_json` | 名称为主键，角色数量按机器顺序保存 |
| `clusters` | `deployment_id, cluster_id, name, revision, phase, created_ms, tracing`，包引用、锁定版本及角色参数 | 部署 ID 为主键，集群号和名称分别唯一。可选的 `package_sha256` 引用 `packages` |
| `machines` | `machine_id, host, pctl_port, prepared_ms` | 以目标机返回的 `machine_id` 为主键，固定 IPv4 地址 `host` 唯一。端口为空表示本机。最近一次准备成功的时间不代表当前在线 |
| `cluster_machines` | `deployment_id, machine_id, ordinal` | 主键为部署和机器 ID，部署内位置唯一。`machine_id` 引用 `machines`，不同集群可复用同一机器 |
| `instances` | `deployment_id, instance_id, ordinal, role_name, machine_id, port, overrides_json` | 主键为部署和实例名，组合外键指向本部署的机器。`(machine_id, port)` 全库唯一 |
| `operations` | `operation_id, deployment_id, revision, action, instance_id, error_code, output_tail` 及执行结果 | 操作 UUID 为主键。按 `(deployment_id, started_ms, operation_id)` 建索引 |
| `operation_steps` | `operation_id, step_no, kind, instance_id` 及执行结果 | 主键为操作和步骤序号，外键指向操作 |
| `events` | `deployment_id, event_id, received_ms, time_ms, level, kind, source, instance_id, object, operation_id, trace_id, span_id, attributes_json, error` | 主键为 `(deployment_id, event_id)`，时间索引为 `(deployment_id, received_ms, event_id)` |

集群分别保存锁定的 `pinned_version, management_api` 和参数快照 `template_flags_json, flags_json`。操作和步骤各自保存 `status, started_ms, finished_ms, error`。执行状态从 `running` 变为 `succeeded`、`failed` 或 `interrupted`。启动失败时保留最多 40 行、8 KiB 的输出尾部。

每个集群另存 `last_event_id` 和 `events_from_ms`，分别表示本部署最后提交的事件号和清理后的时间下界，初值都为 0。两者独立于配置版本 `revision`，编辑配置时不覆盖它们。操作表对 `(deployment_id, operation_id)` 加唯一约束，事件通过可空的组合外键关联同一部署的操作。事件中的实例名是发生时的快照。`clusters.observed_json` 暂存上次观察的进程健康状态，两个查询者同时发现同一变化时只记录一次。

### 配置与编号

1. 创建或复制前，用独立短事务原子递增 `last_cluster_id`，提交后才使用该号。超过 `4294967295` 拒绝创建。保存草稿失败可以留下空号，删除集群也不回收。禁止从当前最大集群号重建计数器。
2. 准备成功即登记机器。再次准备时核对机器 ID、管理端 ID、地址和端口，匹配才更新准备时间。单台失败不回滚其他机器。保存集群、机器关联、实例和端口预留使用同一事务。删除集群仅解除关联，保留机器及 daemon。实例停机仍占用端口。分配时排除 pctl 监听端口和 Yama 已登记的外部节点地址，启动前由目标机器重新检查端口。
3. 编辑使用 `WHERE deployment_id = ? AND revision = ?` 更新并递增版本。更新行数为零时返回冲突，整个事务回滚。远程预检在事务外进行，提交时重新检查版本和端口。
4. 模板应用时展开机器布局并复制角色参数。参数按默认值、模板快照、集群角色覆盖、实例持久覆盖的顺序合并。临时改值只影响运行进程。

持久改参时，先核对进程和原值，更新并回读运行值，再提交 `overrides_json` 和新版本。确认提交失败时，在进程和运行值仍匹配的前提下尝试恢复原值。提交结果不明时先查库核对。各机 daemon 在 `nodes/<deployment_id>/cluster.json` 缓存已提交的快照，持久参数跟随快照同步。快照同步失败要报告，下一次启动前必须先同步到目标版本。

删除 `dev` 后新建同名集群，daemon 队列中尚未拉取的事件仍带旧部署 ID。管理端按部署 ID 丢弃旧记录，新部署不能复用旧游标。删除部署时清理其事件、操作和步骤。

### 操作和外部副作用

部署阶段为 `draft → pinned → installed`。第一次部署锁定核心版本后进入 `pinned`，待心跳和健康检查通过后进入 `installed`。启动失败保留已锁定的程序和失败记录。删除前核实全部进程已停止并确认风险，进入 `deleting` 后再清理各机目录，全部成功才释放名称与端口。

管理机为每个部署保留一把操作锁，CLI 和 Rinne 共用。数据库事务只覆盖短暂的状态变更。一次扩容分为四步。

1. 在操作锁内核对 Yama 和远端机器。需要用户确认时先返回影响范围，确认后重新检查。预览不产生失败操作。
2. 在一个事务里保存新布局、版本和 `running` 操作。提交失败不下发任何配置。
3. 先记录步骤，再在事务外分发配置、注册并启动新增实例、等待心跳。每步完成后记录结果。各机 daemon 按部署和版本拒绝旧配置，相同版本只接受相同内容。
4. 成功或失败写入 `operations`，再尝试记录事件摘要。扩容失败仍保留目标布局，方便补齐缺失实例。

进程退出会释放操作锁。下一次持锁发现遗留的 `running` 操作或步骤时，将它们标为 `interrupted`。查询历史无需连接目标机。重试前查询目标机 daemon，并在 Yama 运行时核实拓扑和集群号。超时或缺少事件都不能证明远程操作没有生效。操作中途无法记录进度时，停止下发后续步骤。数据库不可用时拒绝新的管理变更，已经运行的存储服务继续工作。

## 三种数据库如何共用实现

默认在本机 `$PCTL_HOME/pctl.sqlite3` 建库，首次使用无需启动数据库服务。选用外部库时，在管理机的 `$PCTL_HOME/pctl.toml` 中指定连接文件。Rinne 和 CLI 按同一路径读取配置。

```toml
[database]
url_file = "manager-db.url"
```

连接文件相对 `PCTL_HOME` 解析，权限为 `0600`，内容为一条 `mysql://…` 或 `postgresql://…` 连接串。连接信息只交给管理库驱动，不进命令行、实例环境、日志、事件、Agent 配置或 HTTP 响应。配置错误、远程连接失败、已初始化的库丢失或库标识不一致时明确报错，禁止回退到新建 SQLite。

[存储层](../pctl/src/catalog/mod.rs)使用 `rusqlite`、`mysql` 和 `postgres` 同步驱动，复用 [pctl 的 Rust 工具链](../pctl/Cargo.toml)和现有阻塞任务。三个后端共享表结构与参数化 SQL。[驱动适配](../pctl/src/catalog/sql.rs)处理占位符、类型、连接和错误。每个管理进程复用连接，事务内不执行 SSH、节点 HTTP 或进程等待。

| 约定 | SQLite | MySQL | PostgreSQL |
| --- | --- | --- | --- |
| 并发写 | 本地磁盘上使用 WAL，管理进程内串行写，设置有限等待 | InnoDB，短事务更新计数行 | 短事务更新计数行 |
| 名称比较 | `BINARY` | `utf8mb4_bin` | `COLLATE "C"` |
| 多字段配置 | JSON 文本 | JSON 文本 | JSON 文本 |

集群号和毫秒时间用有符号 64 位整数，端口用 32 位整数。集群号与端口在业务层和表约束中共同校验。名称保留现有大小写语义。需要关联、过滤或约束的字段单列保存，JSON 只承载整体读取的配置和诊断属性。

SQLite 随包提供，选用包含 [WAL-reset 修复](https://www.sqlite.org/wal.html)的版本。每个连接显式[启用外键](https://www.sqlite.org/foreignkeys.html)。WAL 只允许一个写入者。管理操作优先，事件入库使用独立短事务，遇到锁竞争只做有限等待。

三个后端使用同一版数据模型。仅在空目录初始化，建表未完成、发现旧格式或结构不匹配时拒绝写入，避免重新分配集群号。按[项目约定](../AGENTS.md)直接采用新格式，历史数据转换留给未来独立的迁移工具。

## 哪些变化产生事件

首版按控制面状态变化和管理操作结果产生事件，事件量与 IOPS 无关。

| 来源 | 何时发 | 何时不发 |
| --- | --- | --- |
| Yama | 成员心跳超时与恢复 | 正常心跳、相同状态反复上报、查询集群状态 |
| 管理端（CLI 或 Rinne） | 配置变更、部署、扩容、启停、改参、建池和 daemon 升级等操作结果 | 浏览器刷新、步骤轮询、同一次操作的内部重试 |

**I/O 路径不调用事件接口。** Asura 处理文件元数据请求、Oni 读写 Chunk、SDK 发起或重试 RPC 时，即使单次操作失败也不产生事件。请求级诊断沿用日志、指标和 Trace。只有控制面确认成员、Pool 等状态改变时才记录变化。

[Yama Leader](../src/yama/heartbeat.cc) 定期探测成员，检查到期状态的间隔不超过 250 毫秒。每个成员在新任期中的首次有效心跳建立基线。[检查与心跳处理](../src/yama/topology.cc)共用 [`Member::online`](../src/yama/topology.h) 的单调时钟和到期边界。到期时只记录一次离线。若下一次心跳先于检查到达，覆盖旧记录前依次记录离线和恢复。更换登记地址时保留原成员的超时状态。锁内确定变化并记录检测时间，作为事件的 `time_ms`。等待前一批事件、记诊断日志和发送时都释放拓扑锁。查询集群状态不会生成心跳事件。

## 事件怎样到达数据库

```text
Yama ──┬→ 服务日志
       └→ OTel 后台线程 ──OTLP/HTTP──▶ 同机 daemon 的有界队列

Rinne 后台任务 ──HTTP POST──▶ 本机或远端 daemon
              ◀──本次取出的事件──┘
              └→ 按部署写入管理库 events

CLI 或 Rinne ──▶ 提交管理操作和步骤 ──▶ 单独追加操作摘要到 events
```

**Rinne 负责主动拉取。** 启动 `rinne` 时启动[后台任务](../pctl/src/events/relay.rs)，与浏览器访问和页面刷新无关。同一管理机按 `manager_id` 互斥。管理机上有 Yama 时也走同一条路径。纯远程部署无需在管理机启动 daemon，节点无需反向连接 Rinne。`pctl web stop` 暂停拉取，`pctl web start` 重新读取各机队列中还保留的记录。CLI 查询只访问管理库。

### 本机接收

daemon 在[启动 Yama](../pctl/src/lifecycle.rs)时设置 `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT`、`OTEL_SERVICE_NAME` 和 `OTEL_RESOURCE_ATTRIBUTES`。事件接收端单独监听 `127.0.0.1`，与 Trace 导出互相独立。daemon 在 `daemon/otlp-port.json` 记录首次分配的端口，重启时尝试复用。原端口被占用时换用空闲端口并记录日志。已经运行的 Yama 在下次启动时获取新地址。

[接收端](../pctl/src/events/otlp.rs)接受未压缩的 [OTLP/HTTP Protobuf](https://opentelemetry.io/docs/specs/otlp/#otlphttp) `POST /v1/logs`。只解码[协议所需字段](../pctl/src/events/otlp.proto)，忽略普通日志正文。每次请求最多 64 KiB、32 组资源，最多接收 256 条。单机允许同时处理两次导出，读请求体限时 2 秒。

| 字段 | 约束 |
| --- | --- |
| 资源 | `service.name=yama`。用 `pain.deployment.id` 加载本机部署快照，核对 `pain.cluster.id`、`service.instance.id` 和分配 Yama 的机器。每组资源最多 32 个属性 |
| [LogRecord](https://github.com/open-telemetry/opentelemetry-proto/blob/main/opentelemetry/proto/logs/v1/logs.proto) | `event_name` 仅支持 `pain.member.offline` 和 `pain.member.online`，分别记录为 `warning`、`success`。按顺序取发生时间、观察时间或接收端当前时间。保留有效的 `trace_id` 和 `span_id` |
| 事件属性 | 仅 `role`（`asura`、`oni`）、正整数 `node_id` 和 IPv4 地址加端口 `endpoint`。禁止透传其他字段。`object` 形如 `asura:47`，按角色和地址关联实例 |

每个 daemon 的内存队列由本机所有部署共用，按到达顺序最多保留 1024 条。队满时拒收新记录。可解析的批次保留有效记录，按 OTLP 部分成功响应返回拒收条数。daemon 退出时队列丢失。

[Yama 的发送端](../src/yama/events.cc)复用 [OTel 上下文](../src/base/tracer.cc)，独立创建 `LoggerProvider`。`BatchLogRecordProcessor` 最多缓存 1024 条，每批最多 128 条，批处理间隔 250 毫秒。`OtlpHttpLogRecordExporter` 在后台发送，单次超时 500 毫秒，不重试。关闭 Trace 或未部署 Jaeger 时仍能发送。未配置本机接收地址时只记服务日志。

### 管理端拉取和写入

1. Rinne 每秒从[管理库](../pctl/src/catalog/events.rs)查询处于 `pinned` 或 `installed` 且分配了 Yama 的机器，按机器去重。当前只有 Yama 是事件源。最多并发访问 8 台机器，一轮结束后再开始下一轮。
2. Rinne 通过[节点接口](../pctl/src/node.rs)调用 `POST /api/v1/nodes/events/drain`，单次限时 1 秒。daemon 先核对管理端与机器 ID，再取出至多 256 条记录。取出即移除，响应丢失不补发。
3. Rinne 核对响应中的两个 ID，按部署拆分并复查集群号、部署 ID 与 Yama 所在机器。丢弃身份不符、部署已删除或正在删除的记录。事件只用于展示与分析。
4. 每个部署独立提交。短事务将 `clusters.last_event_id` 增加本批条数，再用连续编号插入 `events`。写入失败时记录和编号一起回滚，其他部署照常提交。管理操作摘要也使用这个写入方法。

**日志兜底，传输尽力而为。** 接收端拒收、队列满、网络超时或数据库繁忙都可能丢失事件。daemon 和 Rinne 按类累计丢弃条数和失败次数，限频写入各自的 `stdout.log`，每类每分钟最多一条。首版不做磁盘补发、共享内存或独立 Collector。

## 事件历史如何保留

在管理机的 `$PCTL_HOME/pctl.toml` 中设置保留天数，三个数据库后端使用同一配置。

```toml
[events]
retention_days = 7
```

- 默认 7 天，接受 3、30、90 等正整数，按滚动的 N × 24 小时计算。无效配置报错并禁止清理。服务日志按自己的策略轮转。
- 用管理端入库时的 `received_ms` 计算保留期。保留节点的 `time_ms` 供排障，迟到记录和节点时钟偏差不影响保留期。
- 查询下界取当前保留期起点和 `events_from_ms` 的较大值。即使清理任务暂停，过期行也不可见。每批写入随事务清理，Rinne 启动时及运行期间每分钟也会检查所有部署。清理时推进 `events_from_ms`，按接收时间索引为每个部署删除至多 256 行。该下界只前进，延长保留期不会找回已清理的数据。
- 首版只配置天数。表、索引、事务日志和其他管理数据共用空间，实际容量按数据库监控，无法用事件内容大小准确限制数据库文件大小。

## 通过 pctl 和 Rinne 查询事件

### 供自动化工具使用的只读接口

[`pctl --json cluster events dev`](../pctl/cli/src/main.rs) 和 `GET /api/v1/clusters/dev/events` 共用[查询逻辑](../pctl/src/events/query.rs)。CLI 在管理机上直接查库，无需启动 Web、连接各机 daemon 或联系 Yama。

以下命令分别用于首次查询、翻页和下一轮增量查询。后两条命令的变量取自上一份成功响应的 `data`，只在对应值非空时使用。续读选项单独传入。HTTP 查询使用相同的参数名，去掉开头的 `--`。

```bash
pctl --json cluster events dev --since 7d --instance asura-2 --level success --limit 100
pctl --json cluster events dev --cursor "$next_cursor"
pctl --json cluster events dev --after "$checkpoint"
```

| 参数 | 语义 |
| --- | --- |
| `--since`、`--until` | 按 `received_ms` 查询左闭右开区间，支持 Unix 毫秒值。`--since` 也接受 `30m`、`24h`、`7d` 等相对时长。默认查询保留窗口 |
| `--level`、`--source`、`--instance`、`--kind`、`--object` | 按结构化字段精确匹配，条件之间取交集。无需解析界面文案 |
| `--limit` | 每页默认 100 条，最多 500 条。这个上限只约束单次返回 |
| `--cursor` | 继续同一查询，沿用初始时间范围、筛选条件、页大小和读取上界 |
| `--after` | 从上一次检查点之后读取新追加的记录，沿用同一组筛选条件 |

标准输出只返回一个版本化 JSON 对象。CLI 和 HTTP 响应的 `api_version` 为 2，HTTP 路由仍使用 `/api/v1`。检查点仅作示意。分析 agent 先核对版本、退出码和 `ok`，只在成功时消费 `data`。

```json
{
  "api_version": 2,
  "ok": true,
  "data": {
    "deployment_id": "f483f481-105e-4f9e-8e5c-38695614279a",
    "from_ms": 1797348801000,
    "until_ms": null,
    "history_limited": false,
    "events": [
      {
        "id": "8195",
        "time_ms": 1797953600000,
        "received_ms": 1797953600132,
        "level": "success",
        "kind": "step",
        "source": "pctl",
        "instance": "asura-2",
        "object": "asura-2",
        "operation_id": "b36548b6-5299-4973-8438-f252db5630e3",
        "attributes": {"action": "deploy", "step": {"kind": "start", "instance": "asura-2"}}
      }
    ],
    "next_cursor": null,
    "head_checkpoint": null,
    "checkpoint": "c-4vF1Q"
  }
}
```

### 分页和增量读取

只查一次近 3 天的事件，用 `--since 3d` 即可。需要定期分析时，分析工具在本地保存表示读取进度的字符串，称为检查点（`checkpoint`）。pctl 无需为每个读取者在数据库里记录进度。

例如，开始查询时最新事件是 100 号，符合条件的最新一条是 98 号。翻页期间又写入 101 和 102。用 `--cursor` 翻完本轮，检查点代表已查到 100 号。下次用 `--after` 传回这个检查点，从 101 号开始筛选。查询和保存检查点都不会删除事件，也不影响其他读取者。

1. 首次查询在短读事务中取本部署的 `last_event_id` 作为上界。按时间及结构化字段筛选，用 `event_id` 倒序返回，额外取一行判断是否还有下一页。事件号是 64 位整数，JSON 使用十进制字符串。未指定 `--until` 时只用编号限定上界，避免漏掉与查询同一毫秒入库的事件。
2. 翻页沿用上界和原筛选条件，增加 `event_id < 上页末条编号`。读到 `next_cursor = null` 为止。两次请求之间不保留数据库连接。相同毫秒写入的多条事件靠编号区分。
3. 最后一页返回 `checkpoint`，记录本轮开始时刻和编号上界，即使没有命中记录也推进。空库从 0 开始。处理完全部页面后再保存检查点。下次 `--after` 只取旧上界之后、新上界以内的事件，包括上轮翻页时新写入的记录。指定 `--until` 的历史查询不生成检查点。
4. 两种令牌都绑定部署 ID 和筛选条件，互斥使用。令牌格式错误返回 `invalid_argument`。同名重建或本轮开始时刻已早于当前保留下界时，续读返回非零退出码和 `error.code = "cursor_expired"`。调用方记录缺口后按时间重新查询，按 `(deployment_id, id)` 去重。

`from_ms` 和 `until_ms` 表示实际查询的时间范围，`null` 表示未指定时间上界。请求超出保留期或翻页时历史被截短，返回 `history_limited = true`。即使为 `false`，也可能有未送达的事件。分析工具可用 `cluster show` 核实当前状态，用 `instance logs` 查看诊断信息。

### 字段和 Web 展示

管理端现有事件的 `source` 为 `pctl`。`attributes` 只保存必要的操作信息，不保存运行参数值。错误记录只携带错误码，操作详情和服务日志单独查询。

[本机接收端](#本机接收)按 OTel Resource 核对部署与实例。成员事件的 `source` 为 `yama`，`event_name` 对应稳定的 `kind`，角色、成员编号、地址放在 `attributes`。不转发日志正文、运行参数值、凭据或业务数据。只有管理端可关联 `operation_id`。

`source` 表示报告组件，`object` 表示受影响对象，`instance` 是受影响的受管实例。Yama 在成员事件中附上目标角色和登记地址，管理端据此关联实例，无法匹配时留空。Yama 的成员编号和 pctl 实例名后缀各自分配，不能互相推算。错误与警告映射到 `error` 和 `warning`，恢复和操作成功映射到 `success`，其余为 `info`。

Rinne 的[集群事件页](https://www.figma.com/design/kQrZSWXDcE3epXUflh65nw?node-id=16-643)每次[读取 50 条](../pctl/web/assets/events.js)。级别、来源、实例、事件类型、对象和接收时间由管理库筛选，与 CLI 使用相同条件。关键词匹配已加载的对象、实例、类型和本地化摘要。对象列优先显示 `object`，实例筛选匹配 `instance`。时间列显示发生日期和时间，未识别的事件名按纯文本展示。

未指定结束时间且有多页结果时，首页额外提供 `head_checkpoint`，以首次查询的事件号上界追踪新记录。Rinne 用它单独发起 `after` 查询，同时保留原来的 `next_cursor` 供用户向前翻页。两条读取路径互不推进。一页能显示全部结果时直接使用 `checkpoint`。需要完整读取历史的工具仍在末页处理完成后保存进度。

[增量刷新](../pctl/web/assets/app.js)时，查看历史的用户可以等读完当前记录后再点击「查看新事件」。指定结束时间的查询不轮询事件。保留范围缩短时显示有效起点，续读过期或部署变更时清空旧结果并提示重新查询。

CLI 用 `pctl --json cluster operations dev` 查看操作历史，用 `pctl --json cluster operation dev "$operation_id"` 查看单次详情。Rinne 通过两个只读接口查询。操作列表由 `GET /api/v1/clusters/{name}/operations` 按开始时间和操作 ID 倒序分页返回。点击操作或关联事件时，通过 `GET /api/v1/clusters/{name}/operations/{operation_id}` 查询步骤和启动输出。即使操作摘要丢失，仍可从操作记录进入详情。

## 已验证的设计假设

在两个独立网络命名空间内，用普通账号验证了抽象套接字互斥。同一命名空间内两个账号并发绑定，4 轮均只有一个成功。另一个命名空间可同时绑定同名套接字。持有进程正常退出或被 `SIGKILL` 终止后，另一个账号都能重新绑定。[daemon 启动流程](../pctl/daemon/src/server.rs)已接入互斥检查，[跨账号测试](../pctl/tests/network.py)验证了同一网络命名空间只能启动一个 daemon。

在 SQLite 3.45.1、MySQL 8.0.46 和 PostgreSQL 16.16 上用临时库建立以 `machine_id` 关联的十张表，三个后端均通过以下用例。

| 场景 | 结果 |
| --- | --- |
| 同一机器 ID 使用另一个地址、同一地址登记另一机器 ID | 两种写入都被拒绝，按原 ID、地址和端口可以更新准备时间 |
| 先准备机器，再创建两个集群 | 未登记的机器不能关联，两个集群可以复用同一台机器，删除集群保留机器记录 |
| 并发创建、编辑、预留端口 | 集群号不重复，同一配置版本或端口只有一个竞争者成功，冲突时回滚 |
| 6 个写入者同时写入 48 条同毫秒事件，翻页期间追加 3 条 | 历史页包含原有记录，增量查询取到新增的 3 条，配置版本不变 |
| 出现跨部署的操作引用 | 事件写入与分配编号一起回滚，原操作及步骤仍可查询 |
| 查询 3、7、30、90 天的边界，清空一个部署的历史后再写 | 各窗口只包含有效记录，事件号不复用，其他部署和管理操作不受影响 |

在临时 C++ 测试中，使用仓库的 OTel C++ 1.30.0 和回环 HTTP 接收进程，验证后台导出、Protobuf 解码和有无 Span 时的关联行为。任务 8 在本机和三个独立网络命名空间中，用临时 C++ 发送端复用受管 Yama 的环境变量。经 daemon 和 Rinne 写库后，CLI 与 HTTP 查到相同的成员事件。纯远程场景中的管理机没有运行 daemon。任务 9 改用真实 Yama，在本机和纯远程部署中停启成员，核对超时与恢复的顺序和条数。

## 实施顺序与验收

编号沿用原提案。下表按任务归纳实际进度。

| 任务 | 已交付 | 验证依据 |
| --- | --- | --- |
| 1. daemon 与 Web 解耦 | [#45](https://github.com/paticcaa/pain/pull/45) 支持独立启停，停止 Web 不影响节点操作 | [服务生命周期测试](../pctl/tests/integration.py) |
| 2. 机器准备 | [#46](https://github.com/paticcaa/pain/pull/46) 在分配角色前准备全部机器，包含远程安装、复用、升级确认和部分失败处理 | [准备与回滚测试](../pctl/tests/integration.py) |
| 2a、2b、4、4a. 机器归属与管控程序拆分 | [#49](https://github.com/paticcaa/pain/pull/49) 实现一机一个 daemon、三个可执行文件和共享管理逻辑。Rinne 和 CLI 直接调用各机 daemon | [跨账号和跨机测试](../pctl/tests/network.py)、[独立构建检查](../.github/workflows/ubuntu.yml) |
| 3. 批量添加 | [#50](https://github.com/paticcaa/pain/pull/50) 统一范围解析和顺序，支持异常筛选、错误浮窗与失败重试 | [解析用例](../pctl/src/machine_list.rs)、[浏览器回归](../pctl/tests/browser.cjs) |
| 5. 管理数据库 | [#51](https://github.com/paticcaa/pain/pull/51) 的[统一存储层](../pctl/src/catalog/)保存机器登记、编号、配置、端口、模板、部署包和持久参数。默认 SQLite，支持 MySQL 和 PostgreSQL | [三后端共用测试](../pctl/src/catalog/tests.rs)、[部署回归](../pctl/tests/integration.py) |
| 6. 操作与步骤 | [#52](https://github.com/paticcaa/pain/pull/52) 的[管理库](../pctl/src/catalog/operations.rs)保存每次部署、扩容和启停的详情，CLI 和 Rinne 可独立翻页查询。中断后核实远端状态再重试 | [三后端共用测试](../pctl/src/catalog/tests.rs)、[扩容中断与恢复](../pctl/tests/integration.py)、[历史详情](../pctl/tests/browser.cjs) |
| 7. 事件存储与 CLI 查询 | [#53](https://github.com/paticcaa/pain/pull/53) [按部署存储](../pctl/src/catalog/events.rs)，按天保留。CLI 和 HTTP 共用时间、筛选、分页和检查点 | [并发入库与保留边界](../pctl/src/catalog/tests.rs)、[命令行续读](../pctl/cli/tests/cli.rs)、[写入失败与跨接口翻页](../pctl/tests/integration.py) |
| 8. 本机 OTLP 与事件汇总 | [#54](https://github.com/paticcaa/pain/pull/54) [daemon 接收本机 OTLP](../pctl/src/events/otlp.rs)，[Rinne 后台拉取并清理](../pctl/src/events/relay.rs)，管理机和远程节点走同一路径 | [模拟发送端](../pctl/tests/otlp.py)、[纯远程与本机部署、重启、隔离和超时](../pctl/tests/integration.py)、[三后端清理](../pctl/src/catalog/tests.rs) |
| 9. Yama 心跳事件 | [#55](https://github.com/paticcaa/pain/pull/55) [Yama 检测成员心跳变化](../src/yama/topology.cc)，[先记日志再异步导出](../src/yama/events.cc)。pctl 查询只记录进程健康变化 | [到期边界、并发恢复和 I/O](../src/yama/test/test_topology.cc)、[本机和接收端停机](../pctl/tests/integration.py)、[纯远程](../pctl/tests/network.py)、[核对 Jaeger 中的心跳 Span](../pctl/tests/monitoring.py) |
| 10. Rinne 事件历史 | [按条件翻页并增量刷新](../pctl/web/assets/events.js)，链接操作详情，提示保留范围和缺口 | [首屏与末页读取](../pctl/src/catalog/tests.rs)、[CLI 与 HTTP 交叉续读](../pctl/tests/integration.py)、[中英文及窄屏交互](../pctl/tests/browser.cjs) |

后续任务各自提交，连同调用方、测试、[pctl 使用说明](../.agents/skills/pain-pctl/SKILL.md)和中英文文档一起评审。尚未接入的依赖先用最小接口验证。

| 待实现任务 | 依赖 | 验收重点 |
| --- | --- | --- |
| 2c. 按机器独立升级 daemon | 2a、2b | 验证同版本不同构建、过期确认、并发冲突、停机升级、断连复查、回滚与部分重试。共用机器只切换一次，所有 Pain 实例 PID 不变 |
| 4b. 核心与管控分开发布 | 2b、4a | 按标签校验版本和产物。只改 Rinne 时另两个文件摘要不变，核心版本不同但 `management_api` 相同的集群各用自己的 `sad`，接口冲突时阻止单独升级 |

Pool 与磁盘状态事件在心跳事件验证后按来源单独评审。整机参数修改另行设计。
