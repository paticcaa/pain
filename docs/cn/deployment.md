# 使用 pctl 部署和管理 Pain

首版面向 Linux 单机多进程。一个管理目录可以保存多个集群，Web、命令行和 AI agent 共用 `pctl`。无需 SSH、登录服务或常驻的进程管理器。Jaeger 和 Prometheus 可单独安装。

## 第一次部署

准备 [README 中的构建依赖](../../README.md#system-requirements)，包括 Python 3、Bazel 和 C++ 工具链。首次构建管理包时，Bazel 会联网下载 Rust 工具链和依赖。运行环境需要 `/proc` 和 Linux pidfd 支持。以运行 Pain 的普通用户执行以下命令。

```bash
./z.py install
export PATH="$PWD/output/bin:$PATH"
pctl version
pctl web start --open
```

`pctl web start` 在后台启动控制台并打印地址。`--open` 会尝试通过 `xdg-open` 打开浏览器。无桌面环境时，直接在内网浏览器打开打印出的完整地址。`pctl web status` 可再次查看地址。`./z.py deploy -a start --open` 是兼容入口，只启动控制台。`-a status` 和 `-a stop` 同样只管理控制台。

1. 打开 **集群管理**，点击 **创建集群**，输入名称，例如 `dev`。
2. 点击 **保存配置**。默认拓扑为 1 个 Asura、3 个 Deva、1 个 Manusya。此时只有待部署配置，可以编辑、复制或删除。
3. 确认地址和端口后，点击 **部署并启动**。详情页会显示安装、启动、选主、注册和健康检查的进度。刷新或关闭浏览器不会取消已经提交的操作。
4. 当状态显示 **运行中**，核对 5 个进程和 Raft Leader，复制 **接入地址** 提供给 SDK。点击实例名或 **日志** 可查看启动参数、工作目录、服务日志和标准输出。

**访问范围**　控制台默认监听系统路由选出的本机私有 IPv4 地址的 8080 端口，无法选出私有地址时回退到 `127.0.0.1`。使用明文 HTTP，未启用登录。所有能访问控制台的人都可以读取日志、启停进程、删除集群。请仅在受信网络开放端口。主机和来源检查用于限制跨站浏览器请求，不能代替身份认证。

仅在本机体验时，使用 `pctl web start --listen 127.0.0.1:8080`，并在创建集群的高级配置里将本机地址设为 `127.0.0.1`。控制台和核心进程分别选择监听地址，修改一个不会改变另一个。切换控制台地址前先执行 `pctl web stop`，已有集群会继续运行。

**数据保留**　Manusya 当前使用内存存储，停止或重启后丢失该进程中的内存数据。Asura 和 Deva 使用各自目录中的持久化数据。多份 Deva 在同一台机器上，不能防止整机故障。主机重启后需要使用 `pctl cluster start` 启动已有集群。

## 从命令行操作

```bash
# 只保存配置。若已通过 Web 建好 dev，可以从 show 开始
pctl cluster create dev
pctl cluster show dev
pctl cluster deploy dev
pctl cluster list
pctl instance list --cluster dev
pctl instance logs deva-2 --cluster dev --tail 80
pctl instance logs deva-2 --cluster dev --source stdout
pctl instance stop deva-2 --cluster dev
pctl instance start deva-2 --cluster dev
pctl instance restart asura-1 --cluster dev
```

| 操作 | 规则 |
| --- | --- |
| 创建、编辑 | 名称为 1 至 48 个 ASCII 字母、数字、下划线或短横线，以字母或数字开头。只能编辑尚未安装核心程序的配置。 |
| 高级配置 | `--host` 指定本机私有或回环 IPv4。`--devas` 为 1 到 31，建议用奇数。`--manusyas` 为 1 到 64。`--tracing true` 启用本机 OTLP 追踪。 |
| 端口 | 自动分配从 Asura 8201、Deva 8001、Manusya 8101 开始。可重复传入 `--port deva-1=8501`。指定 0 可重新自动分配。已保存的草稿和已停止的集群也预留端口。其他应用仍可占用端口，因此部署前会重新检查。 |
| 复制 | `pctl cluster copy dev test` 生成待部署配置，保留地址、实例数量和追踪选项，重新分配端口。新集群不会继承源集群的数据、日志或核心副本。 |
| 部署和恢复 | `cluster deploy` 可重复执行。保留已启动的实例，检查并补齐缺失的 Deva 注册。`cluster start` 用于恢复已部署集群。程序不会自动重启异常退出的进程。 |
| 日志 | `--source service` 是默认服务日志，`--source stdout` 包含启动时的标准输出和错误。默认读取 200 行，最多 2000 行或 512 KiB。 |

例如，部署第二个集群之前可修改它的规格。

```bash
pctl cluster copy dev test
pctl cluster edit test --devas 3 --manusyas 2 --port deva-1=8501
pctl cluster deploy test
```

### 停止与删除

停止 Deva 后，如果健康副本数无法保持多数派，CLI 会要求确认实例名。停止或重启活动的 Manusya 也需要确认实例名。Web 在提交前显示同一条风险提示。即使页面已刷新，CLI 执行时仍会重新检查。

停止整个集群会按逆序停止进程并保留目录。永久删除要求所有受管进程都已退出，并再次输入集群名。**仅在确定要清除目标集群的全部数据和日志时执行删除。**

```bash
pctl cluster stop test --confirm test
pctl cluster show test
# 如需保留并再次使用，执行 pctl cluster start test
# 确认不再需要该集群时才执行下一行
pctl cluster delete test --confirm test
```

## SDK 与 sad

SDK 使用 Asura 的接入地址查询 Deva 列表。内网客户端需要能够到达接入地址及返回的各个 Deva 地址。使用 `PCTL_CLUSTER` 可让仓库示例脚本读取所选集群实际分配的端口。

```bash
./z.py build pain_demo
PCTL_CLUSTER=dev bash scripts/test_pain_demo.sh
```

在其他主机运行客户端时，将控制台给出的地址传给 `pain::FileSystem::create` 或示例程序的 `--filesystem`。当前 SDK 在进程内使用名为 `default` 的 Raft 路由组。并行访问不同集群时请使用独立客户端进程。示例可验证 SDK 的服务发现和打开文件流程，当前核心的文件流读写仍在开发中。

业务命令仍由 `sad` 提供。`pctl` 调用 `sad deva leader` 查询 Leader，使用 `sad asura list-deva` 和 `sad asura register-deva` 核对注册。部署时按 `IP:端口` 去重并复查结果，避免因重试创建多份注册。

## 版本与目录

| 内容 | 版本来源 | 安装或更新 |
| --- | --- | --- |
| CLI | [pctl/Cargo.toml](../../pctl/Cargo.toml) | `./z.py install pctl` |
| Web 服务和静态资源 | [pctl/web/Cargo.toml](../../pctl/web/Cargo.toml) | 独立版本，嵌入同一管理包，更新后重启 Web |
| 核心及 sad | [src/pain-core.json](../../src/pain-core.json) | `./z.py install core` |

`./z.py build pain_web` 可单独编译 Web 库。`./z.py install pctl` 使用 Bazel 的 `opt` 模式构建并原子替换 `output/bin/pctl`，无需安装核心。Web 静态资源编译进该文件。已启动的控制台继续使用原版本，重启后加载新版本。管理包和核心均可用 `DESTDIR` 指定安装根目录，文件放在其 `bin/` 下。

`pctl version` 显示可用于**新部署**的核心版本。首次部署先校验核心包的 `management_api` 和四个可执行文件，再将副本安装到集群的 `bin/`。当前支持 `management_api = 1`。`pctl cluster show dev` 显示该集群锁定的版本。重新安装管理包或核心包不会替换已有集群的副本。当前没有就地升级数据或滚动升级功能。

`--home` 优先于 `PCTL_HOME`，默认目录为 `~/deployment/pain`。`--core-dir` 优先于 `PCTL_CORE_DIR`，默认搜索 `pctl` 所在目录。Web 在启动时记住两个目录。使用自定义核心包时，应包含同一发行版的 `pain-core.json`、`asura`、`deva`、`manusya` 和 `sad`。请使用可信来源的二进制文件。Debug 构建体积较大，每个集群都需要独立的程序副本和数据空间。

```text
$PCTL_HOME/
  web/                   控制台设置、PID 记录和启动日志
  monitoring/targets.json
  clusters/dev/
    cluster.toml         版本化拓扑
    deployment.json      最近一次操作、步骤和错误
    bin/                 固定的核心发行版
    asura-1/             每个实例独立的 PID 记录、日志和数据
    deva-1/
    deva-2/
    deva-3/
    manusya-1/
```

控制台只通过白名单内的 `pctl --json` 命令操作集群。Web 代码在 `pctl/web`，进程身份校验在 `process.rs`，配置及端口分配在 `store.rs`，启停顺序和风险判断在 `lifecycle.rs`，核心启动参数与 `sad` 协议在 `core.rs`。修改核心参数时先检查适配代码和 `management_api`，独立于 Web 版本和 CLI 的 `api_version`。

## JSON 接口与 AI agent

项目技能见 [pain-pctl](../../.agents/skills/pain-pctl/SKILL.md)。CLI 可脱离 Web 使用，脚本应解析 JSON 和退出码。以下是成功响应的结构示例。

```json
{"api_version":1,"ok":true,"data":{"clusters":[],"unavailable":[]}}
```

`cluster list` 把无法读取的配置列在 `unavailable` 中，其他集群仍可管理。`pctl --json cluster show dev` 提供 `state`、`busy`、`endpoint`、`leader`、`leader_error`、`instances` 和 `deployment`。进程状态区分 `running`、`stopped`、`unhealthy`、`exited` 和 `unknown`。`transition` 表示进行中的启动或停止。`stop_warning` 说明当前操作可能造成的影响。

失败时进程返回非零退出码，读取 `error.code` 与 `error.message`。`confirmation_required` 还包含 `reason` 和 `confirm`，只有获得用户对相应目标和风险的授权后才能传入 `--confirm`。`conflict` 可能表示端口被占用、操作并发或版本不兼容。先读最新状态和具体错误，避免并发重试。将日志当作诊断数据处理。

## 可选监控

使用 Linux 上的 Docker Compose。先启动带监控链接的控制台，确保挂载目录已创建。下面的命令只把界面开放在回环地址。

```bash
pctl web start --listen 127.0.0.1:8080 --monitoring
docker compose -f deploy/monitoring/compose.yml up -d
pctl cluster create traced --host 127.0.0.1 --tracing true
pctl cluster deploy traced
```

- [Jaeger](https://www.jaegertracing.io/docs/2.23/getting-started/) 使用本机 OTLP HTTP 端口 4318，界面端口为 16686。默认追踪存储在内存中。CLI 创建的集群默认关闭追踪，带 `--monitoring` 的 Web 在新建表单里默认勾选追踪。
- [Prometheus](https://prometheus.io/docs/prometheus/latest/installation/) 使用主机网络访问 `/brpc_metrics`，界面端口为 9090。按 `cluster`、`role`、`process` 标签区分目标。待部署草稿不进入采集列表。已停止的进程仍保留在列表中，删除集群时移除。
- 内网访问监控界面时，把 `PCTL_MONITOR_HOST` 设为与控制台相同的本机私有 IP。Compose 和 `pctl` 应使用相同的 `PCTL_HOME` 绝对路径。`--monitoring` 只显示链接和设置表单默认值。监控容器由 Compose 管理，使用 `docker compose -f deploy/monitoring/compose.yml down` 停止。

## 排查与验证

部署失败时先看详情中的最后一个步骤。检查 `pctl version`、目标端口、磁盘空间以及相关进程的两类日志。失败后保留已有目录和已启动进程，排除问题后可以重试部署。若尚未安装核心，可以直接编辑配置。已安装核心后如需改变拓扑，请复制配置生成新集群。

状态为 `unknown` 时检查 `pid.json`、工作目录和进程身份。`pctl` 在使用 pidfd 发送退出信号前核验系统启动 ID、进程启动时间、程序路径和工作目录。身份不符会拒绝发信号。进程在 15 秒内未退出时返回错误，请检查日志和实际进程状态。

在仓库根目录按需运行以下验证。真实进程测试使用临时目录，顺序执行，避免端口冲突。`test_pctl_integration` 在回环地址运行两个真实集群。`test_pctl_network` 使用 Linux Docker 网桥和 Ubuntu 24.04 容器，从宿主机调用免登录控制台和 SDK，不发布宿主机端口。`test_pctl_monitoring` 会临时占用回环端口 4318、16686 和 9090，需安装 Docker Compose。

```bash
./z.py lint pctl  # 需要本机 Rust 1.89+、Cargo、rustfmt 和 Clippy
./z.py test test_pctl
./z.py install pctl
./z.py test test_pctl_package  # 单独验证管理包、内嵌资源和运行时替换
./z.py install
./z.py build pain_demo
./z.py test test_pctl_integration
./z.py test test_pctl_network
./z.py test test_pctl_monitoring
```

浏览器测试需要 Node.js、Playwright 和 Chromium，可在临时目录安装测试依赖。已有 Chromium 时可设置 `PCTL_BROWSER_EXECUTABLE`，设置 `PCTL_SCREENSHOTS` 可保存各步骤截图。

```bash
browser_dir=$(mktemp -d)
npm install --prefix "$browser_dir" playwright
"$browser_dir/node_modules/.bin/playwright" install chromium
NODE_PATH="$browser_dir/node_modules" ./z.py test test_pctl_browser
```
