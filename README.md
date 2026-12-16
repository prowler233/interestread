# InteretRead（正在构建中）

现有流程已经接入 FastAPI：HTTP 接口提交任务，PostgreSQL 保存状态和配置快照，Redis/Celery 唤醒独立 worker 执行原有六步流程。

## 本地一键启动

在 WSL/Linux 项目根目录执行下面一条命令，即可启动工作台、API、Celery worker 和任务投递器。

```bash
./start
```

打开 [个人工作台](http://127.0.0.1:8000/)。按 **Ctrl+C** 一起停止本次启动的进程。无需再单独启动 Vite、Uvicorn、Celery 或投递器。

| 需求 | 运行其中一条即可 |
| --- | --- |
| 本次不检测或使用 OpenCLI | `./start --no-opencli` |
| 8000 端口已被其他应用占用 | `./start --port 8080` |
| 强制重建前端 | `./start --build` |

`./start` 默认检查当前 WSL/Linux 环境的 PATH 和 nvm 目录；发现 OpenCLI 后读取只读能力目录，未安装时仍启动 Local Worker，用于 NewsNow、RSS/Atom 和 URL 读取。无需另开终端，也无需再输入设备名称或复制令牌：本机客户端持久化稳定 client_id，首次启动自动打开带一次性密钥的已登录 InterestRead 网页配对页，确认后自动领取并保存设备凭证（本地配置文件权限 0600）；重连或重启复用同一设备记录。经网页配对的设备自动授权其发现的能力，未登录、离线或临时检测失败的来源在信息源页统一置灰并保留已保存选择，恢复连接后自动生效。页面顶部显示本机客户端、OpenCLI 与浏览器连接状态。旧参数 `--opencli` 仍兼容。

Local Worker 启动时读取 OpenCLI 的 `doctor`、分页 `list` 和 `auth status` 结果。连接后约每 90 秒检查一次状态，每 10 分钟更新目录，信息源页每 5 秒自动同步。客户端不会主动登录。浏览器断开时，依赖登录的命令暂停使用，明确支持公开读取的命令仍可单独授权。平台身份和浏览器配置留在本机。

Workflow 全选仅包含可用且有授权的来源。离线时可手动勾选并保存已启用的 NewsNow 和 Feed。暂不可用的已保存来源可在保存前反复取消和恢复勾选。新建任务时可以单独选择本次可执行的来源，默认设置保持不变。保存来源和创建任务均无 200 个来源的数量限制。单次任务的 `max_items` 默认 200 条，按规范化 URL 去重后的资讯计数。个人 Workflow 运行时，工作台和资讯库通过同源认证的 `GET /api/workflow/progress` 接收 SSE。采集、正文处理、筛选与入库可以同时进行。入选项累计 100 条或首条等候 3 秒时提交，批尾不足也提交。资讯库根据已提交数量和任务结束信号更新当前页，保留搜索条件。反向代理应关闭此接口的响应缓冲。

前提是已安装 uv，已准备服务端配置，PostgreSQL 和 Redis 可连接。前端首次构建或源码更新时需要 WSL 中的 Node.js 24 和 npm。启动器按需安装前端依赖并构建，等 API 完成数据库迁移并就绪后启动后台任务进程。它不会启停共享数据库、Redis 或可选的追踪容器。公网 HTTPS 部署仍使用独立进程管理。

工作台可筛选进行中的任务。资讯详情默认用个人分析密钥识别事件，高级选项可手工指定规则。事件页按需刷新库内关联，展示时间线、来源分布与证据。资讯默认 30 天归档、90 天过期，按小时清理过期正文和摘要，保留事件与报告证据。

[个人配置与全局配置清单](docs/configuration.md) 记录每个设置的归属、存储位置、修改方式、覆盖顺序和设备授权边界。

## Vue 个人工作台（分步部署）

前端在 `frontend/`，使用 Vue 3、TypeScript 和 Vite。在 WSL 安装 Node.js 24 和 npm 后，首次部署或更新前端时从项目根目录执行以下命令。

```bash
npm --prefix frontend ci
npm --prefix frontend run build
uv run uvicorn src.main:app --host 127.0.0.1 --port 8000
```

访问 [个人工作台](http://127.0.0.1:8000/)。注册默认关闭，首次使用可按下文创建账户。仅按本节分步启动 API 时，执行任务还需启动投递器和 Celery worker。仅部署 API 时可跳过构建，此时根路径返回 503。独立构建时请将整个 `frontend/dist/` 随后端部署到同一相对路径。

开发时可另开终端运行 `npm --prefix frontend run dev`，Vite 将 `/api` 转发到本机 8000 端口。生产使用同源 HTTPS 和 `API_PUBLIC_MODE=true`。不要将个人密钥、数据库连接或服务端环境文件放进前端目录。

工作台显示任务配额和分页记录，页面可见且有活动任务时每 15 秒刷新。资讯库支持搜索已保留资讯、阅读正文并创建事件。事件追踪显示分来源的去重资讯数、事实时间线和原文链接。手动规则要求至少两个不同的原文短语。刷新事件会创建独立任务，可从工作台返回对应事件。

### 忘记账户密码

具有服务器及项目数据库操作权限的维护者可以在项目根目录运行 `uv run python -m src.manage reset-password --username admin`。将 admin 换成目标用户名，在终端两次输入新密码。此操作会撤销该账户的全部会话，保留个人配置、密钥和业务数据。账户名 admin 不授予管理权限，后台权限须由服务器终端单独授予。

### 自助找回与管理后台

普通用户从 `/login` 登录或注册，在个人账户安全页 `/#security` 输入当前密码并用邮件验证码绑定恢复邮箱。通知邮箱不会自动成为恢复邮箱。忘记密码时在登录页输入用户名申请重置，使用 10 分钟内有效的一次性验证码设置新密码。未绑定时由服务器维护者核实身份后使用上述终端命令。部署前配置 SMTP 并开启 `SMTP_ENABLED=true`，在实际收件箱验证收信。

仅在可信单机测试时设置 `API_LOCAL_ADMIN_TEST=true`，用 `./start` 启动后访问 `/admin`，自动登录唯一启用的管理员。独立测试会话有效期 30 分钟。本机程序也可能取得管理权限，禁止转发端口。正式部署设置 `API_LOCAL_ADMIN_TEST=false`、`API_PUBLIC_MODE=true`，普通登录页隐藏后台入口，管理员仍在 `/admin/login` 使用账户密码登录。

管理员使用同一账户密码从 `/admin/login` 登录，访问 `/admin`。仅在服务器终端对已有账户运行 `uv run python -m src.manage grant-admin --username NAME --migrate` 授权，使用 `uv run python -m src.manage revoke-admin --username NAME` 撤权。角色变更会注销旧会话。后台可查看任务状态、账户和操作记录，调整普通用户并发与每日额度、停用或启用账户、强制退出、申请向已验证邮箱发送重置邮件。后台不展示用户密钥和调查正文。

`API_REGISTRATION_ENABLED=true` 允许开放注册。管理员可以在后台暂停或恢复注册，状态写入服务器的 `config/registration.json`。多实例部署需共享此可写文件所在的持久化目录。环境开关关闭时后台不能重新开放注册。

### Agent 调查详情

新建 Agent 任务后自动进入调查详情，也可从工作台点击「调查详情」重新打开。排队和运行期间，页面可见时每 6 秒读取一次 `GET /api/runs/{run_id}/analysis/progress`。任务完成后停止轮询。可在详情页取消运行或申请恢复失败任务。

| 页面 | 数据口径 |
| --- | --- |
| 执行过程 | 当前计划中的已完成子任务数和总数。重新规划会改变分母。工具按调用记录计数，重试和缓存复用单独标记。耗时从任务提交时起算，包含排队。 |
| 证据来源 | 调查中的保留候选仅代表相关性。结束后按资讯 ID 关联发现、原文引句、最终引用和图表样本。 |
| 可视化报告 | 使用同源用户会话加载已保存报告，支持下载离线 HTML。查看报告不会重新采集或调用模型。 |

执行记录过期后隐藏计划、工具和临时候选，仍可访问已保存的最终来源和报告。进度接口按当前用户隔离，工具摘要不返回工具参数、结果正文或模型消息。旧任务没有分步计划或筛选记录时不补造历史数据。

## 任务追踪与 Jaeger

在项目根目录启动追踪容器。API、投递器和 Celery 仍按下节启动，三者使用相同的服务器环境设置。

```bash
docker compose -f compose.tracing.yaml up -d
docker compose -f compose.tracing.yaml ps
```

将以下设置加入服务端 `.env` 并重启已有业务进程。示例配置默认关闭导出。端点是完整的 OTLP/HTTP traces 地址。

```dotenv
TRACING_ENABLED=true
TRACING_ENDPOINT=http://127.0.0.1:4318/v1/traces
```

1. 在 `POST /api/runs` 响应的 `trace_id` 或 `X-Trace-ID` 中取得 32 位十六进制标识。已有任务可查询状态、`diagnostics` 或 `analysis/trace`。标识由任务 UUID 稳定推导，关闭导出时仍可用于关联，历史记录不会自动补发。
2. 打开 [Jaeger](http://127.0.0.1:16686)，选择服务 `interestread` 或直接访问 `http://127.0.0.1:16686/trace/<trace_id>`。查找提交、Outbox 投递、Worker、采集、模型、工具和终态写入的耗时。投递器经 Celery 消息头传递 W3C traceparent。恢复和重投沿用同一 trace，每次调用生成独立 span。未启用追踪时创建的任务可能缺少根 span。
3. 检查 Span 状态、耗时、父子关系和 `error.type`。异常 Span 记录 `exception` 事件（仅异常类型，不重复发送堆栈或业务正文）、错误状态和 `duration_ms`，并沿 API 提交、Outbox、Celery Worker、本地采集领取/回传传递 traceparent。应用不向 Jaeger 发送业务 ID、重试计数、异常正文或完整堆栈；保留服务名、操作名、Trace ID、Span ID 和协议所需元数据。OTLP 默认直连 Collector（`TRACING_TRUST_ENV=false`），导出线程带短超时和失败熔断；Collector 不可用或队列满时快速失败，不阻塞业务，只在限频窗口记录一次告警；任务状态以 PostgreSQL 为准。

Python 结构化日志按组件持久化到 `.state/logs/`（可用 `INTERESTREAD_LOG_DIR` 修改），默认单文件 10 MB 轮转保留 5 份（`INTERESTREAD_LOG_MAX_BYTES`、`INTERESTREAD_LOG_BACKUP_COUNT`）。异常边界日志包含文件名、函数名、行号、异常类型与脱敏详情、完整调用栈、请求目标、耗时、重试次数及业务上下文，并对 API Key、Token、Cookie、密码和敏感查询参数脱敏；同一异常只在最深边界完整记录一次，上层保留业务失败摘要，高频重复按 30 秒窗口聚合。完整异常仅保存在日志，PostgreSQL 错误表仍只保留精简五字段，Trace 不保存完整异常信息。

Collector 接收本机 4318 端口的追踪，通过容器内网转发给 Jaeger。Jaeger 用单实例 Badger 保存，默认保留 168 小时。数据卷为 `interestread-tracing_badger`，使用 `docker compose -f compose.tracing.yaml down` 停止并保留数据，不要附加 `-v`。配置见 `config/tracing/`。Jaeger UI 是运维视图，可查看所有任务的追踪元数据，未接入应用用户认证。两个端口仅绑定本机，远程运维可使用 SSH 端口转发，勿直接对外发布。

### 如何把错误、链路和日志对应起来

| 位置 | 核对内容 |
| --- | --- |
| PostgreSQL | `processing_errors` 只保存 `run_id`、`stage`、`error_type`、`reason`、`occurred_at`。用户主动取消只更新任务状态，临时重试不写长期错误表 |
| Jaeger | 按 `trace_id` 找链路，按 `span_id` 找具体执行，查看 Span 状态、错误类型、耗时和父子关系 |
| Python logging | 按 `run_id`、`trace_id` 和 `span_id` 过滤结构化运行事件。日志去向和保留时间由现有进程环境决定 |

从 `GET /api/runs/{run_id}/diagnostics` 获取按任务推导的 `trace_id`。用日志中的 `span_id` 定位具体调用。新任务的来源覆盖情况看 `source_results`，不再往 `source_failures` 重复写错误详情。旧任务保留已有采集结果。Agent 模型调用、工具调用和重试事件仍按恢复需求及追踪期限保存，不再新增 SQL 链路标识。

迁移 `20261213_19` 将长期错误表裁减为五列，并移除模型和工具调用表的 `span_id`。升级前备份需要保留的旧字段，降级仅恢复结构。`GET /api/runs/{run_id}/errors` 的每项及 Workflow 结果中的 `errors` 同样只返回五个字段。关闭导出时日志中的 `span_id` 为空。

## 启动 API

在 WSL/Linux 的项目根目录执行（现有 PostgreSQL、Redis 必须可连接）：

```bash
uv sync
```

首次运行前，复制示例配置并填写 `.env` 中的数据库、Redis 等连接信息：

```bash
cp .env.example .env
cp config/crawl.example.yaml config/crawl.yaml
cp config/filter.example.yaml config/filter.yaml
cp config/agent.example.yaml config/agent.yaml
cp config/llm.example.yaml config/llm.yaml
```

已有本地配置时跳过对应的复制命令，避免覆盖。`.env` 和实际 YAML 配置已被 Git 忽略；示例文件可提交。个人 Agent 调查前，在服务器 `llm.yaml` 中开放模型并配置 `USER_CREDENTIALS_ENCRYPTION_KEY`，登录后通过个人凭据接口保存分析 Key；搜索 Key 单独保存。`agent.yaml` 的 `ai` 段决定服务器默认选择。全局 AI Key/URL 入口已移除；旧部署使用 `python -m src.manage migrate-ai-credentials --username NAME` 迁移。详见 [统一模型接入](docs/llm.md)。


先启动 API。它会自动创建配置指向的数据库（若尚不存在），并应用迁移。首次建库需要 PostgreSQL 账号具备建库权限，已有数据库只需具备其表的迁移权限。

分别在三个终端启动，三者都从项目根目录运行：

```bash
# 终端 1：HTTP 服务
uv run uvicorn src.main:app --host 127.0.0.1 --port 8000
```

```bash
# 终端 2：独立执行者；执行关键词采集任务或 Agent 调查任务
uv run celery -A src.worker:celery_app worker --loglevel=INFO
```

```bash
# 终端 3：从数据库读取投递记录，发送到 Redis；故障后可独立重启
uv run python -m src.worker
```

访问 http://127.0.0.1:8000/docs 可查看和调用接口。无需修改现有 YAML。
当前 Redis 6.0 环境使用 Celery 5.6 与 Kombu 5.6，依赖已限制版本；不能单独升级到要求 Redis 6.2 的 5.7 系列。

## API 调用

```bash
# 使用服务器当前配置创建一轮处理；立即返回 202、run_id 和查询地址
curl -X POST http://127.0.0.1:8000/api/runs \
  -H 'Content-Type: application/json' -d '{}'

# 将下面的 RUN_ID 替换为返回的 run_id
curl http://127.0.0.1:8000/api/runs/RUN_ID
curl http://127.0.0.1:8000/api/runs/RUN_ID/result

# 查看当前保留的完整资讯
curl 'http://127.0.0.1:8000/api/news?limit=20'
```

| 方法 | 路径 | 作用 |
|---|---|---|
| POST | /api/runs | 创建完整采集、解析、筛选、统计、补字段及入库任务 |
| GET | /api/runs | 分页查询任务，可按 status 筛选 |
| GET | /api/runs/{run_id} | 查询排队/执行/终态、统计、错误数量及投递情况 |
| GET | /api/runs/{run_id}/result | 查询处理结果；排队和执行中返回 409 |
| GET | /api/runs/{run_id}/errors | 分页查询错误，包含错误 ID 和发生时间 |
| POST | /api/runs/{run_id}/cancel | 取消排队或执行中的任务；重复取消不重复写错误 |
| POST | /api/runs/{run_id}/resume | 恢复未最终提交的失败任务或执行权已过期的任务 |
| GET | /api/news | 分页查询主表完整资讯，默认只查 kept；支持标题 q、当前来源 source_id |
| GET | /api/news/{news_item_id} | 查询一条完整资讯 |
| GET | /api/news/{news_item_id}/observations | 分页查询采集历史，可按 source_id 筛选 |
| GET | /health/live、/health/ready | 进程存活、数据库连通检查；不表示 worker 或 Redis 已就绪 |

分页使用 limit（1～100）和 offset，返回 items、total、limit、offset。
资讯查询的 status 支持 kept、excluded、insufficient、failed。新运行的 excluded 只写入本轮汇总，excluded 查询仅返回此前已保存的记录。主表 source_id 是最近一次保存的观察来源，追溯已保存的观察请使用 observations 接口。

POST /api/runs 的允许参数示例：

```json
{
  "task_type": "workflow",
  "run_id": "00000000-0000-4000-8000-000000000001",
  "source_ids": ["rss-huggingface"],
  "keyword": {"include": ["agent -> AI"], "exclude": ["广告"]}
}
```

task_type 可省略，使用本人数据库中的 default_task_type；未设置采用应用中性初值 agent，必须提供 question。个人 Workflow 的 source_ids 来自个人设置或本次请求，未选择来源时返回 422；只能选择服务器启用且已授权的来源。
`task_type` 选择执行方式；采集流程仅使用关键词规则，AI 调查统一由 AgentLoop 执行：

| task_type | 选择含义 | 当前行为 |
|---|---|---|
| workflow | 用户指定固定工作流 | 按配置来源执行现有流程 |
| agent | 用户指定 Agent 自主调查分析 | 必须提供 question，基于已入库资讯选择并执行只读工具 |

用户选择的 `task_type`、后端确定的 `resolved_mode` 和选择原因保存到配置快照的 `execution` 中；创建、状态、列表及恢复接口返回这两个字段。重复提交和恢复沿用已保存的选择。请求字段统一为 task_type，不接受旧的 mode 字段；事件接口的 mode: ai/rules 仍表示事件判定方法。

不接受来源 URL、OpenCLI 命令、凭据或文件路径。
个人模式、来源选择和关键词按请求 > 本人数据库偏好 > 应用中性初值合并，不再读取 YAML 或环境变量中的个人默认值。系统任务没有个人层，Workflow 需显式指定模式，可从本次请求提供关键词；来源省略时使用系统启用目录。模型凭据、提示词、来源能力开关和执行上限始终独立从服务端配置读取，不接受个人覆盖。已有任务继续按原快照恢复。
AI 模式需服务器开放模型，并在个人凭据接口中保存本人的分析 Key；事件创建接口不接收密钥。
run_id 可用作客户端幂等 ID：重复 ID 返回已有任务，忽略新请求中的业务参数；要重新执行请使用新 ID。

## Agent 调查分析

先按现有固定流程采集入库，再提交调查问题。Agent 分析期间可以发现信息缺口、调用受控采集工具、依据新信息继续分析；固定采集流程和原有 Agent Loop 保留。

### 分析中的补充采集

四个渠道通过三个信息获取工具提供给 Agent：热榜/RSS 使用 `refresh_sources`，OpenCLI 平台搜索使用 `search_sources`，全网搜索使用 `web_search`。目录查询、库内检索和正文读取等辅助工具仍保留，“三个工具”仅指外部信息获取入口。

工具定义只描述功能、参数、返回内容及限制；如何调查统一由系统提示词决定。`config/prompts/common.txt` 定义通用调查方法，`planning.txt` 负责可验证计划，`executing.txt` 负责当前任务的取证与补查。热榜和 RSS 同样是事件调查来源，按问题相关性和预算考虑拉取一次检查；相关内容可直接作为证据，不能只把它们当热点发现入口。用户可直接指定事件，无需先走热点发现；不固定渠道顺序，也不机械遍历全部来源。

Agent 的采集工具直接由现有来源配置和授权规则生成，不维护第二份“给 LLM 开放哪些来源”的设置。新任务按来源能力分别生成 `refresh_sources.source_ids` 和 `search_sources.source_ids` 的严格枚举：全局、渠道、单来源都启用且当前身份有权使用时才能进入对应工具。没有某类来源时不注册该工具；无可采来源或 `max_collection_calls=0` 时不注册采集及目录工具，库内查询仍保留。

`list_collection_sources` 查询当前仍可执行的来源，返回 source_id、名称、渠道、operation（refresh/search）、是否支持平台搜索及每次采集的条数上限；不向模型公开连接 URL、Shell 参数或请求头。Workflow 的个人来源选择不控制此目录，当前授权仍沿用用户与系统范围：个人可使用启用的 NewsNow/Feed 和本人设备已授权的 OpenCLI 能力，服务器 OpenCLI 只供系统范围使用。

| 工具 | 获取方式 | 参数语义 |
|---|---|---|
| `refresh_sources` | 拉取 RSS、热榜或 OpenCLI 固定列表 | `source_ids` 选择来源，`limit` 限制每个来源条数；`keyword` 可选，只在拉取后匹配标题/摘要/正文，null 表示不过滤；没有 query 参数 |
| `search_sources` | 调用已配置 OpenCLI 的原生平台搜索 | `source_ids` 只能选支持搜索的来源，`query` 必填且不能全为空白，`limit` 限制每个来源条数；不再用完整查询词对平台命中做二次逐字筛选 |
| `search_news` | 检索本人库内及当前任务候选 | 新任务支持空格/逗号分隔多词，任一词召回；按词覆盖、字段权重和观察时间排序，返回可引用的命中片段，支持来源/发布时间过滤和分页 |
| `read_news` | 分段读取已取得正文 | offset/length 使用字符单位，不访问原网页 |
| `fetch_news_content` | 按资讯 URL 获取正文和可用详情 | `news_item_id` 与 `url` 二选一；已有内容默认复用，`refresh=true` 允许继续补取部分正文；优先已授权 OpenCLI 详情命令，否则读取公开网页，不按原始渠道限制 |
| `web_search` | 调用 DeepSeek 官方 Search API 搜索公开网页 | `query` 必填，1～128 字符；`limit` 为 1～10。使用本人的独立 search 用途 DeepSeek Key，与分析模型及分析 Key 无关 |

两种采集工具共用 `max_collection_calls`，切换工具不会重新获得采集配额；每次最多选择 3 个来源，每来源最多 20 条。每次获取工具交付候选的条数由 `runtime.candidate_batch_size` 控制，默认 20、范围 1～60；库内搜索与 Web Search 同样受此上限和各自 limit 约束。结果提供来源、渠道、发布时间、来源内排名以及 `source_results`、`statistics.fetched_count/matched_count/returned_count`、`has_more` 和失败摘要，帮助模型区分采集失败、来源为空、过滤无命中及候选输出截断。排名仍只在同一来源内有意义，发布时间未知时保留 null。

新任务将相关性筛选单独记录：

| 工具 | 作用 |
|---|---|
| `screen_news` | 批量提交已交付资讯的 keep（保留）、skip（跳过）、defer（待定）和简短相关性理由；不接受分析结论字段，不联网 |
| `list_screening` | 按 pending/keep/skip/defer/all 分页查看本次候选、已交付内容和筛选数量，用于恢复或继续筛选 |

每批获取结果真正交付模型后，程序在 PostgreSQL 分析会话登记未筛项；未交付的缓存候选不视为已筛。AI 结合标题、摘要和已有正文判断相关性，程序只校验记录和执行边界。有 pending 时，下一次模型行动只能先提交筛选或查看筛选列表，不能直接继续补采、读取详情、重规划跳过筛选或提交分析。筛选完再进入原有子任务分析与独立复核，不增加另一套 Agent Loop。

正文读取在命中旧工具缓存前也检查当前状态：skip 项先改为 keep/defer 才能补读；defer 可补读澄清，分析及复核引用只接受 keep 项。仍有待定候选时，分析须说明未纳入的范围限制。程序不替模型判断事实或相关性，keep 不等于事实已经证实。既有逐字引用、预算、执行权及来源授权检查继续生效。

“保留”只是进入可用证据池，不要求每条资讯分别写结论，也不把全部全文一次传给模型。执行阶段按子问题选择相关保留项，复用已取得文字，必要时读取或补取详情，比较事实、观点、冲突和缺口；子任务分析仍经独立复核，最终综合输出 `summary/findings/limitations`。实际使用的引用由 findings.citations 关联资讯 ID 和原文摘录。

最终后端结果的 `sources` 已提供参考来源列表，每条含资讯 ID、标题 `title` 和原文链接 `url`，服务器从实际引用证据生成，不要求模型拼写标题/URL。按资讯 ID 去重，保留但未引用、跳过及待定项不列入参考来源；无可引用证据时保持空列表并说明限制，不编造参考文献。该结构可直接以“文章标题 — 原文 URL”展示，现已提供下述 HTML 报告查看及下载，完整业务 Web 前端仍待后续实现。

### HTML 调查报告

新任务最终结论固定为三行：**结论 / 依据 / 待确认**。每行尽量 40 字以内，程序限制标签后的内容最多 80 字，拒绝额外前言或长段格式，沿原有纠错机制要求模型修正。summary 仍为同一字符串字段，详细发现、完整限制及标题/URL 参考来源保留；不新增一套分析或模型调用。内部 conclusion_protocol=brief_v1 固定在新任务快照，旧任务仍接受原 summary 并兼容展示。


`GET /api/runs/{run_id}/report` 返回完整 HTML；追加 `?download=true` 下载单文件报告。沿用现有 Bearer 认证和用户范围，当前账户只能读取自己的报告；系统共享密钥只能读取系统范围。任务尚未完成、没有分析结果或属于 Workflow 时返回 409，跨用户任务返回 404。现有 JSON 结果接口保留。

报告从已保存结果生成，不调用模型或发起补采。默认展示引用资料、域名分布、复核结果和调查图表。点击发现编号可回查原文，结论、详细分析、限制与参考资料默认折叠。域名按原文主机名计数，同一机构可能有多个域名。按资讯 ID 去重的引用总量包含图表样本，无法识别域名的资料仍计入占比分母。没有数据时保留空状态。

#### 云端存储与全局规则

面向公网的实例设置 `API_PUBLIC_MODE=true`，通过 HTTPS 访问根路径 `/`。该模式优先于 `API_AUTH_ENABLED`，业务接口仅接受用户会话，匿名和共享 API Key 都无法访问系统任务。内部系统接口如有需要，单独运行在受限网络，开启 `API_AUTH_ENABLED=true` 并设置独立的 `API_KEY`。首次启动 API 自动迁移到 `20261213_20`。多个实例共用服务器配置、PostgreSQL、Redis、队列名和同一份受保护的 `USER_CREDENTIALS_ENCRYPTION_KEY`。

#### 个人工作台

- 默认关闭注册。可由管理员创建账户，或设置 `API_REGISTRATION_ENABLED=true` 开放注册。通过可信反向代理提供 HTTPS，仅信任来自该代理的客户端地址头。避免在代理日志中记录 Cookie、授权头和请求正文。
- 登录页调用 `POST /api/auth/web-login`，公开模式使用 Secure、HttpOnly、SameSite=Strict 的主机 Cookie。同源网页请求使用 `X-InterestRead: web`。原有 API 客户端继续使用 Bearer。退出只撤销当前会话，`PUT /api/me/password` 验证当前密码，成功后撤销全部会话。
- 在个人设置中选择 Workflow 来源和关键词。通知邮箱仅保存地址。分析和搜索密钥分别加密，服务商和模型可在创建 Agent 任务时选择。工作台分页显示任务记录，可下载成功任务的离线报告或采集结果。
- `GET /api/me/usage` 返回当前用量。任务与投递在同一事务内校验，超额返回 HTTP 429 和 `Retry-After`。补采使用原有 Agent 预算。Redis 限流不可用时受保护的请求返回 503，仍可退出。

| 环境变量 | 默认值 | 计数范围 |
| --- | ---: | --- |
| API_ACTIVE_RUNS | 3 | 每人排队中和运行中任务合计，包括事件刷新和恢复 |
| API_DAILY_RUNS | 50 | 每人每日新任务，UTC 零点重置，重复提交同一 ID 和恢复不重复计数 |
| API_REQUESTS_PER_MINUTE | 120 | 每账户所有设备共享，退出除外 |
| API_LOGIN_PER_MINUTE | 10 | 登录按 IP，改密按账户，分别计数 |
| API_REGISTRATIONS_PER_HOUR | 5 | 每 IP 注册请求 |

| 管理范围 | 持久化位置 | 修改方式 |
| --- | --- | --- |
| 全局来源、采集限制、模型目录、调查策略 | `config/crawl.yaml`、`filter.yaml`、`llm.yaml`、`agent.yaml`、`config/prompts/` | 管理员维护，个人选择不改写文件 |
| 全局展示与评测规则 | `config/report_policy.json` | 管理员设置展示域名上限、单项引用目标和复核定义。读取报告时加载，修改后不改写原始证据 |
| 个人偏好和密钥 | `user_preferences`、`user_credentials` | 按登录账户隔离，个人密钥加密 |
| 任务、资讯、事件和复核 | `processing_runs`、`news_items`、`events`、`report_reviews` | 按业务分表，以用户 ID 或父任务确定归属。系统范围独立，个人结果不写共享文件 |

#### 如何判断一份报告能否采用

1. 先确认任务是否完整，查看限制与缺失来源。没有发现时不计算百分比。
2. 用 `GET /api/runs/{run_id}/evaluation` 读取当前报告的 `result_hash`、引用篇数和复核标准。默认每项发现对照 2 篇资料。该目标用于提示薄弱项，一份一手公告也可能充分，多篇转载也可能只对应一条证据。
3. 按报告顺序核对每项发现与原文的对象、日期、数字和单位。用个人会话调用 `PUT /api/runs/{run_id}/evaluation`，逐项填写 `supported`、`uncertain` 或 `contradicted`，另用 `answered` 标记是否回答了问题。以下示例对应两项发现。

```json
{
  "result_hash": "替换为上一步返回的64位哈希",
  "answered": true,
  "verdicts": ["supported", "uncertain"]
}
```

4. 再次打开报告查看复核分布。涉及核心结论的冲突应先核查，待核实项单独保留。未复核时 `review_counts` 为 null。复核只能通过接口提交，离线 HTML 只展示导出时的结果。同版重复提交整体替换，过期版本或项数不符返回 409。人工复核表达使用者的判断，不能直接推断模型整体准确率。

#### 如何定位一次任务异常

先请求 `GET /api/runs/{run_id}/diagnostics?limit=20&offset=0`。结合任务状态、终止原因、投递异常和租约状态查看倒序异常记录。成功任务也可能有已经纠正的历史错误。记录条数包含各层上报和重试，不等于故障次数。

| 环节 | 排查入口 |
| --- | --- |
| `dispatch_policy`、`worker_start` | 投递次数、队列与 Worker 启动配置 |
| `trace_cleanup`、`session_open`、`model_setup`、`agent_setup` | 追踪清理、会话创建、模型凭据或工具初始化 |
| `model`、`model_validation` | 按记录 ID 和 turn_id 查询 `analysis/trace?kind=model_calls`，核对 HTTP 状态、调查阶段和校验反馈 |
| `tool`、`tool_retry` | 按调用 ID 查询 `analysis/trace?kind=tool_calls`，核对工具、尝试次数和关联模型调用 |
| `fetch`、`parse`、`filter`、`enrich`、`store` 等 | 从同一任务的 `errors` 接口核对来源与错误详情 |

当 `trace_expired=true` 时不再展示模型和工具事件。仍可读取任务错误与已保存结果。诊断列表不返回工具参数、模型输入或响应正文。

服务编排位于 `src/service/report_service.py`，模板与自包含 CSS 位于 `src/reports/`。模型文字作为纯文本转义，外链仅允许无凭据的 HTTP(S)，不引用外部字体、脚本或样式资源。响应禁止缓存，报告文件不包含登录令牌；已有客户端以认证请求获取 HTML 后可展示或下载，浏览器直接访问认证接口仍需按现有认证机制提供凭据。

内部 `screening_protocol=relevance_v1` 仅为新任务快照协议，旧任务缺省不启用，恢复继续沿用原流程。取舍、理由、更新时间和关联工具调用保存在现有证据 JSON，调用历史沿用分析追踪，不新增业务表或迁移；修改可逆，同参数 keep→skip→keep 能再次生效，同一调用的中断重放不重复覆盖结果。调查上下文独立注入各状态数量，压缩后仍能用 `list_screening` 找回候选与取舍。

工具调用参数示例（来源必须已启用且已授权）：

```json
{"name":"refresh_sources","arguments":{"source_ids":["zhihu"],"keyword":null,"limit":10}}
```

```json
{"name":"search_sources","arguments":{"source_ids":["reddit-machinelearning-search"],"query":"agent memory","limit":10}}
```

工具协议使用任务快照，恢复时不会因为新启用来源而扩大范围；执行前再次核对当前配置，关闭来源、关闭渠道/总开关或更换采集目标会阻止旧任务继续调用该来源。当前配置降低条数上限时取较小值；新增来源或来源 URL/OpenCLI 命令变更需新建任务才能使用。此处是执行权限复核，不改写原业务快照、预算或已保存证据。配置读取失败不会回退到旧快照继续联网采集。

来源采集复用 `service/source_service.py` 和原有工具注册机制；全网搜索通过独立 `web_search` 调用当前模型服务商的搜索 API。本地设备按用户授权的只读搜索或榜单能力执行任务，模型不能提交命令行。

### 使用模型服务商自身的全网搜索

全网搜索与 OpenCLI 的区别在获取入口：前者检索公开网页，后者执行所选平台的原生命令。二者都可能取得事实或观点，热榜/RSS 也可能直接命中相关报道或公告；由系统调查指令根据证据缺口选择来源，不按结论类型固定分配工具。涉及平台观点时仍需明确实际覆盖，平台能力不可用应报告缺口。全网也可能索引平台页面，同一帖子、转载或链接不能因路径不同就算独立证据。

结果的 `retrieval_scope` 分别标识 `public_web`（公开网页检索）、`platform_native`（所选平台原生检索）和 `source_refresh`（来源刷新），结合各条 `channel`、`source_id` 及原始 URL 追踪证据。OpenCLI 实际可读内容取决于已配置命令与授权，不默认具备评论、全文或登录内容读取能力；检索无命中不证明平台无人讨论，少量命中也不代表平台整体观点。规划和执行提示词已加入这些分工与覆盖约束，但仍需真实模型评测验证选工具的质量。

当前接入 DeepSeek 的官方 Search API：`POST https://api.deepseek.com/v1/tools/search`，不是网页抓取第三方搜索引擎，也不是调用模型后假定它已经联网。新个人任务在服务器 `llm.yaml` 启用独立搜索配置、且本人保存了 `search/deepseek` 凭据时注册 `web_search`。分析可以使用其他服务商，不自动复用分析 Key。执行时从数据库父任务确定用户并读取独立搜索 Key；模型不能指定请求地址或凭据。系统范围不提供个人 AI 凭据；依赖原全局 Key 的任务需登录账户后新建。

`CRAWL_ENABLED` 和渠道开关控制 NewsNow/Feed/OpenCLI 来源采集，全网搜索的可用性由服务器独立搜索配置及本人的搜索凭据决定；`max_collection_calls=0` 同时禁用来源补采和全网搜索。

搜索与读取接口协议依据 [DeepSeek Search API](https://api-docs.deepseek.com/api/search/) 和 [Search & Fetch 官方说明](https://api-docs.deepseek.com/guides/search/)。新任务发送 `query`、`count` 及 `need_content=false`，先取得标题、链接和搜索摘要；旧快照保留原有请求行为。支持服务商的站点、语言与时间限定语法，返回标题、链接、搜索摘要与可用正文。服务商额外生成的 `summary` 不作为原文证据；搜索摘要仍未经原网页独立核验。缺少正文时保持空值，不编造全文；有正文时可用 `read_news` 继续分段读取。分析阶段选中候选后，可用辅助工具 `fetch_news_content` 获取正文和详情，再核对和引用；不会在 Workflow 初筛中逐条抓取。新任务使用 `content_v2` 协议，参数为 `news_item_id` 或 `url`（二选一）和 `refresh`（默认 false）。已有内容足够时直接复用；部分正文不足或还需详情时设为 true，允许再次获取。

正文读取按 URL 和授权能力选择路径。优先使用仍有效的原任务 OpenCLI 详情能力。系统任务没有匹配详情命令时，可以用 OpenCLI 内置 `web read` 补取配置 `platforms.web_read_hosts` 中的 HTTPS 原文，包括 RSS 已提供的文章链接。主机必须同时出现在任务快照和当前服务端配置中，OpenCLI 在浏览器内取正文，输出到标准输出。此能力需要 OpenCLI 及可用的浏览器连接，普通用户的服务器 OpenCLI 执行权限仍由现有规则控制。网页阅读不可用或失败时，可使用已授权的 [DeepSeek Fetch API](https://api-docs.deepseek.com/api/fetch/) 读取公开内容。详情命令执行失败按现有错误和重试机制报告。

部署时，在启动 Celery worker 的同一用户和环境中确认 `command -v opencli` 能找到命令，再用 `opencli doctor` 检查浏览器连接。首次验收可先在这个环境运行 `opencli web read --url https://huggingface.co/blog/allenai/molmoweb2 --stdout true --download-images false`。加入主机授权后创建新的系统任务。正文补取在候选筛选后进行，每次联网读取消耗一个补采名额。例如一次 RSS 刷新和两篇正文补取至少要三个名额。

OpenCLI 详情复用原有执行器、超时、输出大小限制和字段解析，在已有平台来源下可选声明 `detail.command/args/url_hosts/fields`；必须使用实际存在的只读适配器命令，URL 主机精确匹配，`{url}` 为独立参数。见配置示例中的注释说明，不新增另一份适配器目录。普通用户仍无服务器 OpenCLI 登录态权限，个人设备的动态发现仅面向搜索与榜单。OpenCLI 详情可独立于 DeepSeek 搜索开放；公开网页回退才要求可用的官方连接及费用预算。

资讯 ID 只读取本人范围或本次候选；直接 URL 先在同一范围查找可复用资讯，否则创建本次候选，最终引用才入库。拒绝带凭据和显式私有地址。正文及可用作者/时间等元数据进入现有 PostgreSQL 证据快照，补取后刷新读取缓存，保持已有标题和 URL 身份。成功请求的结果按工具幂等键保存，主动补取后的中断重试也能复用结果；旧任务继续沿用原参数和恢复协议。

结果沿用 Redis 会话候选缓存、PostgreSQL 已交付证据快照及最终引用事务，使用用户范围的资讯身份，正式入库渠道为 `web`、来源为 `deepseek-web`。中断恢复复用已完成结果，最终提交前缓存丢失时仍可使用证据快照。`web_search`、`fetch_news_content` 与刷新/平台搜索共用 `max_collection_calls`，整体时限、工具重试、执行权及取消检查继续生效；HTTP 429/5xx 按现有策略有限重试，401 等永久错误不重复使用相同凭据重试。

Search 与 Fetch API 按次计费，不能把模型 Token 费用当作全部调查费用；搜索或正文补取执行后总费用保持未知，`usage.external_cost_unknown=true`，`usage.cost_usd=null`，保留已知模型成本。当前未接入按次费用预算结算，因此配置 `cost_budget_usd` 的任务不开放全网搜索及付费公开网页读取；已授权 OpenCLI 详情与已有内容复用不受该外部费用限制。尚未真实验证账户对该搜索接口的访问权限、余额或搜索质量；专项及回归使用模拟响应，不发出付费请求。

### 候选证据与恢复

任务创建时保存服务器的采集来源、提示词和工具协议快照，请求头凭据执行时重新读取。新任务由服务端写入 `collection_tool_protocol=search_refresh_v2`，不是需要用户配置的开关。此前任务保留 `collect_news` 的原参数和筛选语义，恢复不会切换工具名称或幂等范围；新任务自动使用拆分工具。模型不能传入任意 URL、Shell 或采集命令，候选返回可引用的资讯 ID、原文片段及来源，之后可用 read_news/search_news 继续分析。

Agent 补采候选先进入按会话隔离的 Redis，24 小时 TTL。任务、检查点和已交付的证据快照仍持久化到 PostgreSQL。分析结束时，最终引用的新资讯、采集观察及分析终态同事务提交；其他候选不进入正式库。成功后清理缓存，失败保留至 TTL。缓存丢失时可以使用已交付证据快照恢复；从未交付的候选可能需要重新采集。固定关键词流程保留原有最终入库方式。

补采提交会更新本任务查询工具的缓存范围，相同查询可以获取新入库的数据，之前的空结果不会挡住新证据；旧调用与结果仍保留用于追踪。

失败来源和空结果会反馈给模型，由它换来源、调整查询或结束并说明限制。此闭环不会保证信息一定充分，也不会保证真实模型一定正确判断缺口；仍需真实来源及模型联调。此前创建且不含采集来源快照的分析任务保持原有工具范围。

目前完成的是基于库内资讯的 Agent 闭环：模型选择工具、顺序执行、结果回填、结构和引用校验、会话持久化、恢复、取消、预算及 Hooks 均已实现。测试采用模拟模型和隔离 PostgreSQL，验证程序行为，不代表真实模型的调查质量已经验收。

工具分别用 Pydantic 声明参数，注册表据此生成模型的严格输出结构；新增工具不需要修改 Agent 核心的参数字段。上下文压缩保留近期完整消息，并从早期记录提取带资讯 ID、URL 的逐字证据、已查参数和待核实问题；原文摘录不经过模型改写，不代表已经独立核实。完整消息和原始证据仍可从追踪记录读取。

查询工具读取本站数据；刷新和平台搜索工具允许按配置来源联网补采，最终引用的新资讯才正式入库。库内检索支持标题、摘要和正文的多词字面匹配、相关性排序及命中片段，尚无语义检索；论文与事件工具读取已存数据，不触发事件刷新。引用校验仍只保证原文与来源对应，不保证结论在语义上成立。

```bash
curl -X POST http://127.0.0.1:8000/api/runs \
  -H 'Content-Type: application/json' \
  -d '{"task_type":"agent","question":"Nova 召回事件有哪些证据，来源时间有何差异？"}'
```

省略 task_type 时使用本人数据库保存的 default_task_type，未设置采用 agent；传入 task_type 只影响本次任务。已移除 task.yaml 和 TASK_DEFAULT_TASK_TYPE 的运行时读取。缺少 agent 所需 question 时返回 422，不自动切换模式。独立分析不接受 source_ids、keyword 等采集参数；Workflow 使用个人或本次请求的来源与关键词，自主调查问题使用 agent。

Agent 逐轮提交经过结构校验的行动，程序顺序执行工具并将结果回填，再由模型选择下一步或结束。复用现有模型结构化输出适配层，不依赖模型服务商原生多工具协议。首批七个基本工具：

- search_news：新任务检索本人已入库资讯及本次候选，包含非 kept 记录。query 按空白或中英文逗号等分隔成 1～12 个去重词，大小写不敏感，任一词命中召回；search_field 可选 title/content/all，后者涵盖标题、来源摘要和正文。覆盖更多词优先，同覆盖数时标题匹配权重大于摘要、正文，再按最近观察时间和 ID 排序。可限定 source_id 和带时区的 published_after/published_before，并对合并去重后的结果统一分页；发布时间未知不命中时间条件。不做隐式中文分词、同义词扩展或向量检索。
- read_news：分段读取已取得的正文，不访问原网页。
- fetch_news_content：分析中按资讯 ID 或 URL 获取正文及详情，可用 refresh=true 补取部分正文；优先已授权 OpenCLI 详情，无对应能力时读取公开网页；共用采集预算，付费公开读取标记费用未知。
- news_history：查询采集观察时间、来源内排名及正文指纹，不提供历史正文。
- paper_info：读取已存 arXiv/DOI 论文元数据，不调用外部论文服务，不推断同行评审状态。
- list_sources：分页列出实际采集过的来源、资讯数量和最早/最近观察时间，不读取来源连接配置。
- search_events：按事件标题关键词分页查询已有事件，返回事件 ID。
- read_event：通过 event_id 分页读取已关联的来源证据版本，可继续引用其原文；不刷新事件，保存的版本可能早于当前正文。

工具在 service/analysis_service.py 的 build_analysis_tools() 组装。新增工具时定义参数模型和执行函数并注册 Tool；参数校验、超时、重试、执行记录、结果复用和 Hooks 共用现有循环机制。

最终 finding 必须引用实际工具结果中的资讯 ID，引用文字逐字匹配工具返回的标题、摘要或正文；来源 URL 由服务器从工具证据补齐。此校验检查引用有效性，不自动证明观点的语义正确性。

默认模型业务参数配置在 agent.yaml 的 ai 段，允许模型及请求/响应协议在 llm.yaml 中维护，个人分析与搜索 Key 分别加密保存在 user_credentials。服务器默认配置不接受 url/api_key，端点只从 llm.yaml 读取。可将 config/agent.example.yaml 复制为 agent.yaml。配置分成 runtime 和 context 两个经过 Pydantic 校验的部分；环境变量分别使用 AGENT_RUNTIME__*、AGENT_CONTEXT__*，优先于文件。原平铺 YAML 字段不再接受。提示词通过 prompt_file 指定，在任务创建时保存全文、分层配置及有效参数快照；恢复沿用原快照。

初筛结合标题、摘要、来源、时间和工具已返回的 content 大致保留相关候选，已有正文一起看，边界不清的可以先保留，不为初筛逐条额外获取全文。进入具体分析时再按需深入：已有内容够用直接分析，需要更多已取得上下文时分段读取，缺失或不足再补取。正文工具的长度与 has_more 仅辅助读取，列表 has_more 则表示更多候选；二者不证明原网页全文完整。

批次设置位于服务端 `config/agent.yaml`：

```yaml
runtime:
  candidate_batch_size: 20
```

环境变量 `AGENT_RUNTIME__CANDIDATE_BATCH_SIZE` 可覆盖。它是每次工具返回的候选交付上限，不是“攒够 N 条才调用 AI”的门槛，也不是一轮所有工具合计条数的严格上限。同轮工具依次执行完，结果一并交给下一轮模型，模型随即进行相关性判断；不足 N 条仍处理，多工具结果可合并判断。文字较长时，已有 `context.max_tool_chars`、上下文预算及压缩仍可能进一步缩小交付内容。刷新/平台搜索的其余已采候选保留在会话缓存，可按需用 `search_news` 检索，不将未交付内容当作已筛完。设置保存进新任务快照，恢复沿用旧值；旧快照缺省按原 20 条处理，不修改个人配置。

工具说明采用简短能力摘要、具体返回与限制、逐参数说明的结构；调查策略仍放在系统提示词。正文工具根据本任务实际授权说明可尝试的平台详情主机及是否允许公开读取，避免只有本地详情时误认为一定能网页回退。

新任务内部保存 `news_search_protocol=terms_v2`，`search_news` 工具版本为 2；旧任务缺少该标识时保留版本 1 的整段子串匹配及原结果协议，恢复不直接替换检索语义。HTTP 资讯列表与 Workflow 关键词筛选不随之改变。新任务另存内部标识 `content_output_protocol=content_only_v1`：正文统一以 `content` 交付，空表示当前结果没有正文，非空表示已有文字但不保证完整，不另加 `content_available` 或重复的 `match_excerpt/match_field`。库内检索仍返回 `matched_terms`、`relevance` 说明字面排序；正文优先返回命中片段，没有正文命中时返回已有正文开头，避免把“未命中正文”误当作“没有正文”。旧任务保留原返回协议。原文片段沿用引用校验，更多上下文在分析时按需读取。分数只代表字面相关程度，不代表可信度。数据库与候选全局合并分页，仅为最终选中结果读取完整数据库正文；未匹配的残缺候选不会遮蔽库内同 ID 的匹配正文。

系统提示词按“通用规则 + 当前阶段”组装。prompt_file 指定通用规则，phase_prompt_files 的 planning / executing / reflecting / replanning / synthesis 指定五个阶段文件，默认位于 config/prompts/，相对路径以 config/ 为基准。可通过 AGENT_PHASE_PROMPT_FILES__PLANNING 等环境变量覆盖。创建任务时保存全部提示词正文，每轮选择当前阶段作为 system 消息；调用记录和预算估算使用相同内容。恢复沿用原快照，不重新读取文件，提示词修改对新建任务生效。

提示词统一服务于 AgentLoop，按当前调查阶段分工：

| 类别 | 默认文件 | 职责与允许行动 |
|---|---|---|
| Agent 通用规则 | `config/prompts/common.txt` | 输出协议、来源引用、表达规范及不可信内容处理 |
| 初始规划 | `config/prompts/planning.txt` | 提交 `proposal`，定义任务、依赖及完成条件 |
| 子任务执行 | `config/prompts/executing.txt` | 当前任务的 ReAct：工具调用、`task_result` 或 `replan_reason` |
| 独立复核 | `config/prompts/reflecting.txt` | 提交 `reflection`，逐项核对完成条件及证据 |
| 动态重规划 | `config/prompts/replanning.txt` | 提交完整 `proposal`，保留已完成任务定义 |
| 最终综合 | `config/prompts/synthesis.txt` | 提交 `final`，汇总证据、结论与限制 |

每轮只注入通用规则和当前阶段文件，不同时注入其他阶段。阶段切换由服务端决定，格式修正仍使用当前阶段；阶段行动、DAG、预算和引用校验由代码强制执行，编辑提示词不能解除这些约束。`.env.example` 提供全部路径覆盖示例。

runtime 管理轮数、累计 Token/费用、整体时限、调用超时、重试及恢复上限；context 管理上下文字符上限、工具结果大小、模型窗口和溢出恢复。context_window_tokens 需要按实际模型填写；未配置时只使用字符上限。配置窗口后，系统提示词、工具结构、问题、独立调查状态、近期消息及摘要一起计入，并预留模型最大输出和协议余量。没有 tokenizer 时按 UTF-8 字节保守估算，不标作实际 Token 用量。固定指令及结构本身放不下时停止，不裁掉问题或工具参数结构。

### 重试、修正与恢复

所有 retries 都表示首次尝试之外允许再次执行的次数；恢复不重置累计轮数、Token/费用、原始截止时间和同一工具调用的尝试次数。

| 情况 | 自动处理 | 耗尽后的行为 |
|---|---|---|
| 模型超时、连接失败、HTTP 429/5xx | 同一轮、同一模型按 model_retries 重试，默认首次加两次；之后尝试备用模型 | failed，原任务可有限恢复 |
| 模型 HTTP 401/403 | 不重试，也不轮换模型重复使用相同凭据 | model_permanent_error；修复连接设置后可恢复 |
| 其他模型参数/业务错误 | 不重复调用同一模型；可尝试不同备用模型 | model_permanent_error |
| 输出结构或逐字引用不合法 | format_retries，默认一次；附脱敏字段路径、错误类型或引用要求 | format_attempts_exhausted |
| 调查计划未完成、限制说明缺失 | completion_retries，默认两次；将具体缺口反馈给当前模型 | completion_attempts_exhausted |
| 服务端报告上下文溢出 | overflow_retries，默认一次；缩减历史与证据摘要后重试，保留原问题及调查状态 | context_attempts_exhausted |
| 工具超时、临时连接/数据库错误、HTTP 429/5xx | tool_retries，默认一次；同一调用 ID、同一幂等键，每次领取新令牌 | 将错误结果回填，模型可调整参数或策略 |
| 工具参数、权限、文件不存在、业务错误 | 不原样重试，将安全错误结果回填 | 由模型选择下一步 |
| worker 中断 | PostgreSQL 检查点恢复；执行权过期任务由运行中的投递服务重投；failed 任务调用 resume 接口 | 最多 max_resumes 次，默认三次；达到上限恢复接口返回 409 |

等待使用指数退避加抖动，由 retry_initial_seconds / retry_max_seconds 配置；HTTP Retry-After 更长时遵循服务端提示。每次等待写入 retry_scheduled 事件，记录阶段、次数、延迟与安全错误元数据；等待期间持续检查取消、执行权和截止时间。网络重试在每次恢复中重新获得有限机会，累计预算与 max_resumes 共同防止无限恢复。

模型结果重复提交不会重复结算用量。已保存成功响应直接复用；请求已送出但结果未保存时无法排除服务端已收费，恢复可能再次请求，未知用量仍保守预留。这里只恢复完整模型响应，不恢复到流式输出的某个 Token。

### 调查计划与完成复核

新任务使用 AgentAction.proposal 提交 DAG，包含子任务 id、description、depends_on 和 completion_conditions，不接受模型指定状态。服务端 Plan Manager 负责 pending / running / completed / blocked 转换，依赖未完成时禁止执行。计划、当前任务、结果与复核随行动原子提交，独立注入上下文，不因历史压缩丢失。待核实问题用 open_questions 表达；原快照任务仍沿用原 plan 协议。

当前子任务提交 task_result 后进入独立 Reflection 调用，逐项检查完成条件、实际证据及逐字引用；未通过时补证或触发 Replanner。只有服务端验收通过才推进依赖任务。最终提交前还会检查阶段、引用和限制说明；受阻、删去的未完成任务或待核实问题须说明 limitations，状态为 partial。模型复核不能证明语义质量或来源真实性，仍需真实模型质量评估。

迁移 20261129_09 增加四张表：analysis_sessions、analysis_messages、analysis_model_calls、analysis_tool_calls。模型响应和待执行调用先入库，再执行工具；消息和工具结果同事务提交。恢复沿用原问题、提示词、配置及整体截止时间；保留已完成工具结果和已收到的模型响应。模型失败后恢复可重新尝试，累计预算不会重置。工具仅执行白名单内的只读操作，失去执行权后所有提交都会被拒绝。

轮数、预算、截止时间或无进展导致停止时，有已取得的证据返回 partial，否则 failed；模型重试耗尽返回 failed，可恢复。无充分证据的最终结果返回 partial 并说明限制。success/partial 为已提交终态，重新调查需新建任务。

无进展以同一子任务整轮工具名称、规范化参数和结果完全相同为依据，换查询词、分页或回查其他工具不会仅因缓存命中被计为卡住。新任务连续重复达到 runtime.no_progress_limit（默认三轮）后由服务器触发重规划；耗尽重规划额度则进入最终综合并说明限制。轮数与整体预算始终生效，交替重复等更复杂循环最终由这些上限约束。

### 工具调用幂等

工具名称标识能力，tool_call_id 标识一次调用，idempotency_key 用于复用相同操作，attempt_id 标识一次实际领取。它们由服务器生成或确定，不接受模型指定执行令牌。

- 同一轮、同一位置使用稳定 tool_call_id。模型决定重复提交时，不重复写入行动消息、创建工具调用或推进轮数；更换已提交决定的内容、模型调用或工具版本会被拒绝。
- 同一 analysis_session_id 内，工具名称、version 和经过 Pydantic 校验的参数共同确定幂等范围。字段顺序、缺省值与显式默认值不影响结果复用；不同参数、不同工具版本或不同会话不会错误共用结果。
- 数据库唯一约束保证同一会话、同一幂等键只有一个 running 调用。并发重复调用等待已有结果；不同 tool_call_id 各自保存审计记录，实际工具只执行一次，其余标记 reused。缓存命中不消耗实际工具尝试次数，失败结果不作为成功缓存。
- 每次执行或重试领取新的 attempt_id，结果提交同时核对任务执行权版本及领取令牌。相同结果重复提交不会重复回填消息或保存证据，已提交结果不能改写；失权 worker 和过期尝试不能提交。
- 工具实现或参数含义变化时提升 Tool.version；已排队的旧版本调用不会交给新版本执行，模型可按当前工具声明重新发起调用。迁移 20261129_10 增加版本、执行令牌字段及运行键唯一约束。

基础查询工具为只读；补采工具另外通过业务事务防止重复入库。进程在网络返回后、事务提交前中断时，恢复仍可能再次读取；幂等机制不承诺外部请求恰好执行一次。后续通知等工具仍需业务端防重或核对未知结果。

使用 GET /api/runs/{run_id}/result 查询结构化分析、来源、终止原因及用量。追踪接口沿用 API 认证：

```text
GET /api/runs/{run_id}/analysis/trace?kind=messages
GET /api/runs/{run_id}/analysis/trace?kind=model_calls
GET /api/runs/{run_id}/analysis/trace?kind=tool_calls
```

追踪接口支持 limit/offset；messages 同时包含进度事件，可用各 ID 关联模型和工具记录。原始输入输出默认保留 30 天；到期后接口不再返回，后续 Agent 启动时物理清理。最终分析、来源链接和累计用量继续保留。若没有后续任务，物理清理不会自动触发；尚未实现独立清理调度和 SSE。

提供商返回用量时保存实际 Token 数，费用按配置单价计算；单价或用量缺失时 cost_usd 为 null，不报告为 0。预算检查在请求前保守预留输入及最大输出，已知实际用量后结算；缺少用量的调用保留预留额并标记 unknown，未收到响应的请求也可能已产生费用。

设计参考 [learn-claude-code 的最小循环与工具分发](https://github.com/shareAI-lab/learn-claude-code/tree/main/agents) 和 [pi 的上下文、工具校验与事件边界](https://github.com/earendil-works/pi/tree/main/packages/agent)。本项目独立实现 Python 循环和 PostgreSQL 检查点，不引入其 CLI、shell 或文件写入工具。

### Agent Hooks 扩展

`src/agent/hooks.py` 提供按注册顺序执行的异步 Hooks。每次运行由 `service/analysis_service.py` 的 `build_analysis_hooks()` 创建独立注册表，默认接入结构化进度日志。可在这个组装入口注册权限检查、指标或进度推送；也可给 `execute_analysis()`、`execute_run()` 或 `AgentLoop` 注入 `hooks`，HTTP 请求不接收可执行的 Hook 定义。

内部数据模型统一使用 Pydantic：HookContext、HookEvent、HookDecision、HookIssue、工具定义、模型响应和采集统计均在构造时校验。Hook 模型的字段只读，事件数据仍通过深拷贝隔离；使用 model_dump / model_dump_json 序列化，构造时使用命名参数。策略返回值在执行边界再次校验，包括通过 model_copy 构造的对象。

| Hook | 时机与用途 |
|---|---|
| agent_start / agent_end | 本次执行启动、终态提交后；启动事件包含恢复次数 |
| turn_start / turn_end | 一轮开始、工具批次完成或最终行动已保存 |
| before_model | 模型请求前的策略检查；拒绝时不调用模型、不预留模型预算 |
| after_model | 模型响应或失败记录提交后；包含调用 ID、状态及用量 |
| before_tool | 参数校验后、工具执行或缓存读取前；每次重试重新检查 |
| after_tool | 工具结果及消息提交后；包含工具 ID、结果、耗时和 reused 标记 |
| before_finish | 已验证引用的最终分析提交前；拒绝后不通过结果接口发布分析 |
| on_error | 循环中向外抛出的业务或扩展异常；取消和失权通过控制信号处理 |

例如，在 `build_analysis_hooks()` 中给注册表增加策略：

```python
from src.agent.hooks import HookDecision

@hooks.on("before_tool", name="history_access_policy")
async def check_history_access(event):
    if event.data["name"] == "news_history":
        return HookDecision(allowed=False, reason="当前策略未开放采集历史工具")
```

策略钩子（before_model、before_tool、before_finish）返回 `None` 或 `HookDecision(allowed=True)` 表示继续，返回拒绝决定时停止对应操作。策略异常、超时或无效返回值同样阻止执行。工具策略拒绝会作为失败工具结果回填，Agent 可调整计划；模型或最终提交被拒绝时任务以 hook_blocked / hook_error 原因失败。

观察钩子返回 `None`，异常或超时只记录日志；运行期间的错误同时进入分析进度事件。agent_end 在终态事务后执行，其错误只写日志，不改变已提交结果。所有处理函数拿到独立的脱敏数据副本，不能通过修改 event.data 改写实际请求、工具参数、工具结果或最终结论；执行权、取消、预算、参数及引用校验仍由核心代码执行。

每个处理函数的默认超时为 5 秒，可配置 runtime.hook_timeout 或 AGENT_RUNTIME__HOOK_TIMEOUT。Hooks 是服务器端可信 Python 扩展，处理函数应使用可取消的异步操作。运行期间在各处理函数前后检查取消、执行权和截止时间。

HookContext 带 run_id、analysis_session_id、执行权版本以及适用的 turn_id、model_call_id、tool_call_id、attempt；HookEvent.event_id 标识事件，可用于接收端去重。恢复直接复用已完成的模型或工具记录，不重放其完成钩子；待执行工具仍接受当前策略检查。钩子回调与数据库提交不是同一事务，进程中断时事件可能未送达，因此不保证恰好一次投递。可靠通知继续使用 Outbox，而不是依靠回调本身；取消、失权或进程退出时也不保证送达 agent_end。

## HTTP 认证

.env 支持以下可选设置（完整示例见 .env.example）：

```dotenv
API_AUTH_ENABLED=true
API_KEY=自行设置的访问密钥
TASK_QUEUE_NAME=interetread
TASK_WORKER_CONCURRENCY=3
TASK_POLL_INTERVAL=2
TASK_REDISPATCH_SECONDS=30
TASK_REDISPATCH_MAX_SECONDS=600
TASK_MAX_DISPATCH_ATTEMPTS=10
TASK_PENDING_TIMEOUT_SECONDS=3600
TASK_RECONCILE_INTERVAL=10
TASK_RECONCILE_BATCH_SIZE=100
TASK_DISPATCH_RATE_PER_SECOND=5
TASK_QUEUE_HIGH_WATERMARK=1000
TASK_QUEUE_LOW_WATERMARK=500
```

`TASK_WORKER_CONCURRENCY` 控制每个 Celery worker 同时执行的任务数，默认 3（三个执行进程）。每个进程内部用 asyncio 做有界 I/O 并发；Celery prefork 下 asyncio.run 不会让一个进程同时推进多个独立 Celery 任务，设备等待有界并可经 Outbox/Reconciler 重投。修改后要重启 worker。

启用后，任务、资讯、事件及分析追踪接口必须带 Bearer 凭据：用户登录令牌进入该用户的个人范围，共享 API_KEY 仅进入系统范围；共享密钥不能读取个人数据。Swagger 中使用 Authorize 输入相应凭据。下述个人账户接口只接受用户会话。
/docs、OpenAPI 模式说明及健康检查不要求密钥，不包含运行配置或凭据。
未启用认证时，无凭据访问只进入系统范围，携带有效用户令牌仍进入个人范围；无效/过期令牌返回 401，不退回匿名访问。启用却未设置 API_KEY 时服务拒绝启动。

## 用户账户、数据隔离与个人配置

个人默认模式、Workflow 来源选择、关键词和通知收件邮箱仅保存在 `user_preferences`。新账户采用 agent、空关键词和空通知邮箱。首次创建账户时，若知乎热榜可用就预选它。已有账户保持原选择，主动清空后不会重新勾选。可在 WSL 项目根目录创建账户：

```bash
uv run python -m src.manage create-user --username alice --migrate
```

命令交互读取密码且不回显（12～256 字符），`--migrate` 应用已有迁移；账户和中性个人初值同事务创建，重名时拒绝，不覆盖原密码或个人设置。也可通过 `--password-file` 从单行文件读取。命令不要求开放网络注册，不从共享文件复制个人偏好。账户名 admin 不自动授予跨用户或服务器 OpenCLI 权限；共享 API Key 的系统范围仍独立。

旧部署可执行 `uv run python -m src.manage migrate-personal-settings --username admin --migrate`，将旧 task.yaml 默认模式、filter.yaml 关键词及 `.env` 中的旧个人环境变量、SMTP_TO_EMAIL 迁入指定已有账户，再删除个人字段及 task.yaml。数据库值与旧文件冲突时拒绝覆盖和清理；先提交数据库再清理文件，重跑保持个人值，不另存含密钥的文件副本。实际开发库已完成迁移，admin 的原模式、9 个来源和两条关键词规则保留，收件邮箱也已迁入。通知发送尚未实现，邮箱设置不代表已启用通知。

### 管理 Workflow 的三个来源渠道

升级时运行 `uv run alembic upgrade head` 和 `npm --prefix frontend run build`，随后重启 API 与采集进程。登录后打开「信息源」，勾选需要的来源并保存。个人设置页管理包含及排除关键词。全网搜索仅供 Agent 使用。

- NewsNow 的公共目录取自 [上游 sources.json](https://github.com/newsnext/newsnow/blob/main/shared/sources.json)，示例包含 47 个非别名且未停用的来源。旧部署请对照 `config/crawl.example.yaml` 更新公共目录，保留管理员主动停用的项目。目录开关限制服务可用范围，个人选择只写入 `user_preferences.source_ids`。
- Feed 支持 RSS、Atom、JSON Feed。在页面输入名称和公开 URL，验证成功即保存到本人目录。个人地址和每次重定向都要通过公网检查，仅用 HTTP/HTTPS 标准端口，禁止提交私有订阅或携带凭据的链接。删除个人源会同步清理本人选择。
- 同机部署使用 `./start` 即可。只有单独检查目录、设备与服务器分开部署或手动运行 Worker 时，才需要以下命令。请在安装 OpenCLI 的环境执行，远程部署使用实际 HTTPS 服务地址。

```bash
uv run python -m src.local_worker --list
uv run python -m src.local_worker http://127.0.0.1:8000
```

Worker 从 PATH 或 nvm 目录寻找 OpenCLI，启动及每十分钟调用一次分页目录发现。每 90 秒同步登录状态，执行前复查。展开设备，在同一行授权并勾选 Workflow。未登录、离线、检查失败或状态未知时禁用。缺少登录适配器时只开放明确不依赖浏览器的只读命令，仍可能受平台访问限制。授权即时生效，Agent 可用已授权能力，取消 Workflow 勾选不会撤权。解绑立即撤销设备凭证。只支持只读 search 及 hot、trending、latest、top、hot-search、ranking 等列表，搜索需要包含关键词。执行前核对本机命令说明，额外必填参数或没有标题和链接的返回不适用。平台登录由本机维护，Worker 离线时不会回退服务器。设备回传校验任务归属、租约、版本与领取凭证。每次能力同步时清理过期超过一天的设备任务。

登录后先查看 `GET /api/me/settings`：`preferences` 是数据库个人配置，`defaults` 是固定的应用中性初值，`effective` 是个人值与中性初值合并后的设置；`origins` 标记 user_preferences 或 application_default，不再指向个人配置文件。`sources` 展示选中、启用和授权状态，`locations` 说明修改入口。`server` 只返回安全执行限制摘要，不返回连接密钥、请求头、平台命令或提示词正文。此接口仅接受用户会话，新增代码后需重启未自动重载的 API 进程。

建议按以下顺序调整，不必等全部功能完成：

1. `.env` 只保存连接、密钥及部署策略；crawl.yaml 保存受控来源目录和全局能力开关，filter.yaml 只保存查询拆分限制，agent.yaml 和 prompts 保存系统调查策略。task.yaml 已删除；不在文件中保存个人模式、关键词、订阅选择或收件邮箱。
2. 用上述本地命令创建自己的账户，或在开发环境临时开放 `API_REGISTRATION_ENABLED=true` 后通过 `/docs` 注册。登录后使用用户令牌调用个人接口，不用共享 API Key 代替用户；不需要为了本地初始化而开放注册。
3. 通过 `PUT /api/me/preferences` 保存 `default_task_type`、Workflow `source_ids`、`keyword` 和 `notification_email`。这是整体替换，省略或 null 重置为应用中性值；来源列表 [] 表示尚未选择，不能运行个人 Workflow。创建新任务验证效果，已有任务仍按原快照恢复。
4. 订阅周期、设备绑定、来源授权、自定义 RSS 和通知设置在相应功能实现时再增加业务表及迁移；现在不建占位表，不用管理员配置或勾选来源绕过授权。普通用户目前仍不能调用服务器 OpenCLI 登录态。

“本地持久化”也要区分机器：服务器 `.env`/YAML 是整个服务的部署配置；未来 Local Worker 的云端地址、设备身份凭据、OpenCLI 登录态属于那台设备的本地安全存储，不进入共享 YAML、任务快照或普通个人偏好 JSON。设备归属、授权、吊销及订阅状态则由服务端数据库记录。浏览器的临时筛选、面板展开状态可留在本地；需要跨设备同步的个人展示偏好再放用户表。未来若支持个人模型 Key，应单独设计加密凭据存储，不能直接放进 `user_preferences`。

### 数据驱动的 Agent 结果

新任务内部保存 `presentation_protocol=evidence_views_v1`，提供 `analyze_evidence` 与 `list_visual_components`。Agent 在调查执行阶段选取 1～60 篇已交付且 keep 的资讯，计算样本总数、来源/渠道分组或发布时间日分布；最终结构在原 `summary/findings/limitations` 上增加可选 `visualizations`。每项只含 `component`、`dataset_id`、`title`、`finding_indices`，不接受模型填写数值、表达式、HTML 或脚本。组件目录与渲染注册表支持后续扩展，目前为 metric/bar/line/table。

服务端在行动校验、保存决定及最终提交时复算统计，拒绝未知/跨会话数据集、未保留样本、失效数据、重复图表、不适合的数据维度及无效分析关联。条形图需 2～20 类，时间图需 2～31 个连续且已知的发布日期，未知或不连续日期可用数据表；不填造日期、情绪比例、传播链或全网热度。数量单位是“篇”，按用户范围内资讯 ID 去重，重复报道仍可能存在，不能当作独立信源数或真实民意。统计选择与分析意义仍由模型判断，程序只能确保数据与计算可追溯。

`GET /api/runs/{run_id}/result` 返回 `presentation`，含经过校验的组件和服务端冻结的数据集、样本量、口径、时区及逐项来源。HTML 报告用固定前端注册表动态生成 SVG/数据表，默认展示可视化，三行结论和原文按需展开。禁用脚本时仍可看数据表。仅允许应用内固定脚本的 CSP 哈希，无外部库、字体或网络依赖。图表使用的资料与文字实际引用共同进入最终 sources。

最终展示数据复用任务 summary JSON，追踪过期后仍可展示已冻结结果。旧任务沿用原工具快照，也可查看基于最终引用的概览。个人复核另存于 report_reviews。工作台可下载离线报告，自动订阅、圈层语义分类、传播分析和真实模型自主选图质量尚未验收。

账户与个人配置使用 PostgreSQL 保存。迁移 `20261201_13` 新增 `users`、`user_sessions`、`user_preferences`；`20261201_14` 为任务、资讯和事件增加 `owner_id`。已有数据的归属为空，保留在独立系统范围，不自动分配给新注册用户。API 启动自动迁移，也可执行 `uv run alembic upgrade head`。存在个人业务数据时，新迁移禁止降级移除隔离字段，避免把个人数据变为共享数据。

在 `.env` 设置 `API_REGISTRATION_ENABLED=true` 后开放注册，默认关闭；关闭注册不影响已有用户登录。`API_SESSION_TTL_SECONDS` 控制会话有效期，默认 86400 秒，可配置 300～2592000 秒，修改不改变已有会话的过期时间。

| 方法 | 路径 | 认证与行为 |
|---|---|---|
| POST | /api/auth/register | 无需令牌；注册开关开启时创建用户，成功返回 201，重名返回 409 |
| POST | /api/auth/login | 无需令牌；正确凭据换取访问令牌和过期时间，错误返回 401 |
| POST | /api/auth/logout | 用户 Bearer 令牌；撤销当前会话，返回 204，不影响其他登录会话 |
| GET | /api/me | 用户 Bearer 令牌；返回当前用户 ID、用户名及创建时间 |
| GET | /api/me/settings | 用户 Bearer 令牌；查看个人/系统默认/生效设置、字段来源、可选来源状态及修改位置，不返回凭据 |
| GET | /api/me/preferences | 用户 Bearer 令牌；读取本人的个人配置，未设置字段返回 null |
| PUT | /api/me/preferences | 用户 Bearer 令牌；整体替换本人的配置，传 `{}` 清空个人覆盖 |

注册和登录请求均为 `{"username":"alice","password":"自行设置至少12字符的密码"}`。用户名为 3～64 个 ASCII 字母、数字、下划线、点或连字符，首位为字母或数字，统一转小写；密码为 12～256 字符。密码使用随机盐及 PBKDF2-SHA256 派生保存，随机会话令牌仅在登录响应中返回，数据库只保存其 SHA256 摘要；过期、撤销或账户停用后返回 401。密码派生在线程中执行，不阻塞异步 HTTP 循环。

登录返回 `access_token`、`token_type=bearer` 和 `expires_at`，访问个人接口时使用 `Authorization: Bearer <access_token>`。个人配置请求示例：

```json
{
  "default_task_type": "workflow",
  "source_ids": ["rss-huggingface"],
  "keyword": {"include": ["agent -> AI"], "exclude": ["广告"]}
}
```

配置所属用户从会话确定，不接收 `user_id`、模型密钥或其他系统字段；保存不会改写 YAML。创建 Workflow 时校验合并后的来源选择属于当前启用且允许使用的来源；保存个人选择本身不授予权限。统一来源目录和细分授权仍在下一阶段实现。

任务、资讯与观察、事件、分析结果/错误/追踪及 Agent 查询工具均按用户限制访问；跨用户详情、取消、恢复及任务 ID 冲突返回 404，不返回他人记录。资讯身份在用户范围内按 URL + 标题生成，同一用户去重，不同用户互不覆盖正文和标签；事件种子也因资讯身份隔离而独立。后台执行与 Agent 补采从父任务数据库记录恢复归属，最终引用的新证据同事务写入对应用户范围。Redis 继续按分析会话隔离缓存。

个人偏好在创建任务时生效：`default_task_type` 决定缺省模式，`source_ids` 和 `keyword` 只作用于 Workflow；Agent 使用当前全部允许来源。请求显式字段优先；null 或未设置字段采用应用中性初值，空关键词表示不筛词，空来源表示未选择。通知邮箱只供本人查询/修改，不进入采集或分析快照。既有任务按原配置与提示词快照恢复，重复 run_id 不改变原任务，跨用户不复用。

服务器 OpenCLI 可能使用私有浏览器登录态。个人任务只使用本人已绑定设备上已授权且可用的命令；个人配置不能解除这一限制。系统范围保留服务端受控采集能力。

### 全局文件与个人数据库的边界

| 内容 | 保存位置 | 覆盖与约束 |
|---|---|---|
| PostgreSQL/Redis 连接、共享 API 密钥、凭据加密主密钥 | `.env` / 部署环境变量 | 仅服务端读取，不进入个人偏好或任务快照 |
| 采集超时/重试/并发、NewsNow 固定目录、默认 RSS、系统来源开关及静态 OpenCLI 设置 | `config/crawl.yaml`，安全连接项用环境变量 | 用户只能选允许来源，不能提交任意 URL 或命令；来源管理后续扩展 |
| 查询词拆分限制 | `config/filter.yaml` | 仅 search_max_terms/search_max_chars，keyword 字段被拒绝 |
| 默认模型、Agent 预算/超时/上下文、通用和阶段提示词 | `config/agent.yaml`、`config/prompts/`；不含模型端点或个人 Key | 属于系统执行策略，不接受个人偏好覆盖 |
| 注册开关、会话时长、worker 与 Outbox 投递策略 | `.env` / 部署环境变量 | 系统配置，不是个人订阅周期 |
| 服务商协议、端点、允许模型及输出方式 | `config/llm.yaml`，缺省读取 `llm.example.yaml` | 由服务器维护；新任务选择模型时核对白名单，恢复和每次请求复核 |
| 个人分析 Key、个人搜索 Key | PostgreSQL `user_credentials`（加密） | 按本人、用途、服务商隔离，不回退服务器 Key；主密钥在部署环境 |
| 用户默认模式、Workflow 来源选择、包含/排除关键词、通知收件邮箱 | PostgreSQL `user_preferences` | 请求 > 本人记录 > 应用中性初值；不从共享文件读取个人默认值 |
| 用户身份、会话、个人任务及证据 | PostgreSQL 业务表及归属关系 | 身份由认证决定，客户端不能指定 owner_id |
| 个人订阅地址、设备、授权、设备任务 | user_feeds、user_devices、device_jobs | 仅保存设备令牌摘要，平台登录态留在本地环境 |
| 订阅周期 | 后续个人业务表 | 定时调度尚未实现 |

系统示例配置可提交，实际 `.env` 和本地 YAML 不提交。个人选择与来源执行授权分开，不能把“勾选来源”解释为“获得平台账户访问权”。

专项验证：`uv run python -m unittest discover -s tests -p test_accounts.py -v`、`uv run python -m unittest discover -s tests -p test_settings.py -v` 与 `uv run python -m unittest discover -s tests -p test_multiuser.py -v`。设置测试覆盖初始化、并发拒绝覆盖、当前任务实际应用、默认回退、快照稳定、来源授权、配置故障与敏感信息排除；多用户测试覆盖两用户及系统范围、跨用户操作、后台采集、事件候选/工具、Agent 补采中断恢复及引用归属。使用隔离 PostgreSQL/Redis、模拟模型和来源，不调用外部模型或登录平台。

## 任务与持久化

后台任务投递表 `task_outbox` 与 `processing_runs` 在同一事务中登记。迁移 `20261130_11` 增加本轮等待起点与尝试次数，保留既有等待时间和投递计数；部署时先执行 `uv run alembic upgrade head`（API 启动也会自动迁移），再启动新版 Dispatcher。
API 返回成功仅表示任务已持久化，并非已完成采集；不依赖 API 进程的后台函数维持任务生命。
只有 API 启动时任务会保持 queued，需要同时运行 worker 和 dispatcher。

### 个人 Workflow 的设备交接

升级到 `20261216_26` 后，个人 Workflow 的 Celery 入口按阶段运行。每次沿用同一个 `run_id`，先处理已回传的结果，补充空闲的采集与正文请求，刷入合格资讯，再保存 `task_outbox.workflow` 私有检查点并释放进程。检查点保存本轮计数、去重集合、已处理来源、查询进度、设备请求 ID 和待补正文的条目元数据。设备原始回传仍在 `device_jobs` 中。完成或取消时清理检查点，显式恢复失败任务时使用原配置重新开始，已提交观察继续防重。部署时请同步升级 API、Dispatcher 和 Celery，避免旧进程按旧协议继续消费。

- 执行期间由心跳续租。等待设备时，外部状态保持 `running`，`summary.progress.phase` 为 `waiting_device`。原 worker 的执行版本失效，截止时间改用最早的设备超时。设备领取凭证在后续阶段内仍有效，受本人授权、请求代次、超时与取消状态约束。
- 回传与重新排队共用数据库事务。PostgreSQL 的 `LISTEN/NOTIFY` 提醒 Dispatcher 尽快检查 Outbox，消息不带业务数据。并发回传共用同一条待投递记录。即使通知丢失，原有定期投递和租约巡检仍能恢复。超时按来源或正文失败结算。成功交接开启新一轮投递尝试，累计投递数保留。
- 直接调用 `run_pipeline()` 的兼容入口仍可同步等待。Agent 补采与系统任务沿用原执行方式。
- Trace 使用 `workflow.sources`、`workflow.bodies`、`workflow.vector_filter`、`workflow.keyword_filter`、`workflow.batch_write`、`workflow.handoff` 记录各阶段。跨进程的 `workflow.handoff_wait` 包含等待设备和重新调度时间。汇总中的 `execution.active_seconds` 计流水线实际运行时间，`handoff_wait_seconds` 计交接间隔。并行阶段耗时有重叠。

投递进程每隔 TASK_POLL_INTERVAL 秒检查数据库，Redis 暂不可用时保留任务和脱敏错误类型，稍后重试。
投递后没有执行者领取的 queued 任务按指数退避再次唤醒，初始间隔为 TASK_REDISPATCH_SECONDS，上限为 TASK_REDISPATCH_MAX_SECONDS；发送失败使用相同规则。TASK_MAX_DISPATCH_ATTEMPTS 包含首次发送，默认最多 10 次；最后一次发送仍保留完整退避间隔供 worker 领取。投递计数与下一次允许时间保存在 PostgreSQL，Dispatcher 重启不会重置。
TASK_PENDING_TIMEOUT_SECONDS 限制本轮排队等待时间，重复发送不延长时限。任务成功领取后的执行时限由业务流程控制；过期租约回收后开始新一轮等待，但不重置投递尝试次数。
每 TASK_RECONCILE_INTERVAL 秒分批巡检，最多处理 TASK_RECONCILE_BATCH_SIZE 条异常任务：补齐缺失发件箱、回收过期执行权，并将排队超时或次数耗尽的任务标为 failed、记录原因。有效租约与终态任务不受影响。显式 resume 重新开始等待与尝试计数，累计 dispatch_count 保留。
TASK_DISPATCH_RATE_PER_SECOND 限制同一队列所有 Dispatcher 的总投递速率，首次投递和重投共用上限。Redis Lua 原子检查 Kombu 四级优先队列的待消费消息总量：达到 TASK_QUEUE_HIGH_WATERMARK 暂停投递，降至 TASK_QUEUE_LOW_WATERMARK 后恢复。积压统计不包含已经被 worker 预取的消息；预取倍数保持 1。Redis 检查失败时暂停投递，数据库巡检继续；背压不暂停排队超时计时。
上述 TASK_ 参数从 `.env` / 环境变量读取（环境变量优先），变更后重启 Dispatcher；修改队列名或 worker 并发时同时重启 worker。
任务状态接口同时返回累计 `dispatch_count`、本轮 `dispatch_attempts`、等待起点 `pending_since` 与下次允许发送时间 `next_dispatch_at`；终态任务不会因该时间到达而重新发送。超时及次数耗尽的原因通过任务错误接口查询。
执行权失效的 running 任务也可以重新投递；状态、版本和心跳以 PostgreSQL 为准，不读取 Celery 结果作为业务结果。
重复投递只允许一个执行者持有有效执行权，已经提交结果的任务不会再次采集或入库。

恢复沿用原业务配置快照；Agent 同时沿用其提示词快照，连接凭据重新读取服务器设置。仍需保持当前服务器采集配置可读取。
流式流程中已经提交的入选批次保留；尚未刷入内存队列的数据中断后重新采集。同一 run 重试按 `run_id + news_item_id` 幂等更新观察，已保存错误继续保留。
已提交的 success、partial、failed 以及 cancelled 任务不重新处理；重新采集或重筛使用新 run_id。
取消会先持久化状态并撤销执行权，正在等待的外部请求不保证瞬间结束；检查执行权后停止，最终提交会被拒绝。

结果接口的历史排名、筛选结果来自当轮记录，正文来自主表当前内容，不是旧正文快照。
独立分析通过带 question 的 POST /api/runs 创建；已提供离线 HTML 报告，通知尚未接入。

## 验证范围

HTTP 认证、请求校验、配置覆盖、事务回滚、分页查询、重复提交、错误查询、取消、过期恢复和旧执行者失权提交已验证。
另外用临时数据库与隔离队列实际启动 Uvicorn、投递进程、Redis、独立 Celery worker 和本地 Feed HTTP 服务，验证完整调用链。
验证数据、临时队列和临时服务均在验证后清理；不新建持久测试目录。
外部 AI 模型、需登录的 OpenCLI 平台未在这次 API 验证中实际调用。

---

Python 流程入口：`src.service.extraction_service.run_pipeline()`。保留项目原有的 NewsNow、Feed（RSS / Atom / JSON Feed）、OpenCLI 三类采集通道。

## 处理顺序

```text
用户本机 Local Worker 执行 NewsNow、RSS/Atom、OpenCLI 采集与 URL 正文读取
    │ 有界并发领取任务；OpenCLI 共用浏览器会话串行
    ▼
服务器按到达批次：URL 校验 → 本轮 URL Set 去重 → 个人 Redis → 个人 PostgreSQL 历史正文 → 本机读取
    ▼
关键词或 Embedding 混合筛选 → 仅通过项进入 asyncio.Queue + Batch Writer（100 条或 3 秒）
    ▼
阶段结束 → writer.close() 刷入尾批 → 有未完成请求时让出执行位置
    ▼
全部来源与筛选结束 → 从 PostgreSQL 本轮 kept 记录统计与生成报告
```

用户 Workflow 的所有非 AI 来源采集都由本机 Worker 执行（内置 `http_collect`；旧设备已授权 `fetch_url` 时可等价执行）。没有绑定设备、设备离线、未授权或未同步能力时明确失败，不回退服务器抓取。NewsNow、RSS/Atom 与网页读取使用有界 HTTP 并发；OpenCLI 共用本地浏览器会话时必须串行；未安装 OpenCLI 仍可采集 RSS/NewsNow 和读取 URL。

只有通过筛选的资讯由 Batch Writer 直接写入 `news_items` / `collection_observations`，不再写 pending 状态或使用 `_PendingSequencer`。每批事务校验租约和 execution_version；同一 run 的观察以 `run_id + news_item_id` 幂等更新，重试时来源完成顺序变化不会错配。本轮未通过项只保留统计，不保存原始正文，也不修改历史已收录资讯。崩溃时尚未刷出的内存队列随任务重投重新采集，已提交批次保留。

PostgreSQL 历史正文查询按当前用户批量执行（不会逐条查询，也不跨用户）；完整正文可回填 Redis 后直接复用，仍须重新做本轮主题筛选；缺失或不完整时才向本机设备发起 `fetch_url`。进程内复用 Redis 连接池与混合向量模型。语义筛选每批最多 8 条，合批最多等 25 毫秒，阶段尾立即处理。BGE-M3 单次前向同时提取稠密向量和稀疏权重，保持原融合公式和分开的缓存键。ONNX 线程默认 1、推理串行。每个 Workflow 在途正文请求默认 8 个（`local_fetch_window`），设备 HTTP 槽位仍为 4 个。迁移 `20261216_25` 会先把历史 pending 行备份到 `migration_25_*_pending_backup`，再恢复/清理并移除 pending 约束。

## 运行

直接用 Python 执行流程前，先启动过 API 完成数据库初始化。已有数据库也可以手动应用迁移：

```bash
uv sync
uv run alembic upgrade head
```

从项目根目录调用：

```python
import asyncio
import logging
from src.service.extraction_service import run_pipeline

logging.basicConfig(level=logging.INFO)
result = asyncio.run(run_pipeline())
print(result.run_id, result.status)
print(result.summary)
```

默认读取现有配置，不改写 YAML、.env 或提示词文件。`src.service.extraction_service.collect_and_store()` 同样执行上述流程；返回的资讯列表只含筛选保留且成功补字段的资讯。

`src.news.collect` 中的 `collect_result()`、`collect()` 和 `collect_json()` 只执行采集和解析。需要完整筛选和入库时使用 `run_pipeline()`。

源码按业务能力组织，固定执行顺序由服务层编排：

```text
src/
├── news/                       # 资讯采集、解析、筛选及字段补充
│   ├── collect.py
│   ├── parse.py
│   ├── filter.py
│   └── enrich.py
├── events/                     # 事件识别、候选关联、社区与传播分析
├── agent/                      # Agent 循环、上下文与通用工具机制
│   ├── loop.py
│   ├── context.py
│   ├── models.py
│   ├── hooks.py
│   └── tools.py
├── tools/
│   ├── news_tools.py           # 资讯、正文、历史、论文元数据及来源查询
│   └── event_tools.py          # 已有事件与来源证据查询
├── service/                    # HTTP 与后台执行共用的业务服务
│   ├── extraction_service.py   # 编排固定资讯处理流程
│   ├── news_service.py         # 资讯、筛选结果和采集历史查询
│   ├── event_service.py        # 事件创建与刷新
│   ├── analysis_service.py     # 分析任务执行与追踪查询
│   └── run_service.py          # 任务状态、租约、取消、恢复及投递
├── db/
│   ├── tables.py               # SQLAlchemy 声明式模型、共享 metadata 与 Core 表对象
│   ├── database.py             # 初始化、执行权校验及通用分页
│   ├── analysis_store.py       # Agent 会话、消息、模型与工具检查点
│   ├── save_run_results.py     # 资讯及观察结果入库
│   └── failures.py             # 错误记录
├── ai_client.py                # 模型调用适配
├── router.py                   # HTTP 路由与认证
├── schemas.py                  # HTTP 请求和响应模型
├── main.py                     # FastAPI 启动
└── worker.py                   # Celery 执行与 Outbox 投递入口
```

`news/` 和 `events/` 提供具体业务能力；`service/` 组织任务及事务边界。`agent/tools.py` 定义工具及注册机制，`tools/` 中的资讯和事件适配器通过对应业务服务读取数据。采集、事件刷新与 Agent 分析共用 `service/run_service.py` 的租约机制。配置、提示词、数据库迁移和测试继续分别放在 `config/`、`migrations/` 和 `tests/`。

## 仅改 YAML 能改什么

- NewsNow：增删来源 ID、修改开关和条数；请求同一配置 API，通过来源 ID 选榜单。
- Feed：增删 RSS、Atom、JSON Feed 订阅地址、修改开关和条数。
- OpenCLI：修改站点、命令、参数、查询词、字段映射和链接模板。站点和命令必须是已安装 OpenCLI 支持的命令，其输出须符合 OpenCLI 的成功结果结构。
- 筛选：调整包含和排除规则、类别及搜索拆分大小；模型设置在 agent.yaml 中统一管理。

上述操作使用现有 YAML 结构，不需要修改采集器和解析器。字段映射使用已有的统一字段集合；新增一种传输协议、改变 NewsNow 接口结构或扩展统一字段集合，仍属于代码变更。

OpenCLI 的 `fields` 映射直接读取返回条目的字段；支持现有配置中的 `source_updated_at` 和 `version_summary`。映射必须与实际命令输出一致。

NewsNow 和 Feed 入口固定，先采候选再筛选。OpenCLI 固定列表同样先采后筛；带 `{query}` 的搜索命令先确定搜索词。手填 `query` 时直接使用；没有手填时从关键词类别生成。每个来源的多个查询结果合并去重，最终仍受该来源 limit 限制。

来源关闭时不请求，也不计作失败。搜索词规划失败只影响需要自动查询词的来源，不影响固定列表和订阅来源。

平台查询词在采集前按关键词规则确定，不调用模型；固定列表和订阅来源不依赖查询词。缺少正向词时只记录相关搜索来源失败，其他来源继续采集。

## 筛选

关键词模式匹配标题、来源摘要和来源正文，英文忽略大小写。逗号或不同行的条件只需命中任意一个，& 组合要求全部词命中；不再提供 match 配置。-> 后是类别，命中多个类别时将全部类别保存到 tags；未写类别或空 include 时归入“未分类”。空 include 不限制包含词，但没有正向词时无法自动生成平台搜索查询。

exclude 只作用于关键词采集模式，命中后优先排除，不进入分类结果。Agent 调查不读取这些规则，也不将 exclude 注入提示词。分类标签随资讯和采集记录持久化，并通过资讯及历史查询接口返回，可供后续按类别分组、计数和可视化。

采集筛选只使用上述关键词规则。自然语言调查由 AgentLoop 在统一预算、工具注册和持久化机制下完成；旧的兴趣文件、AI 搜索规划和批量筛选入口已移除。 原筛选任务快照包含已移除配置时会拒绝恢复，需按当前配置新建任务；已有 Agent 会话继续使用其模型及提示词快照。

筛选结果沿用 kept、excluded、insufficient、failed 结构供历史查询；新的关键词筛选产生 kept、excluded 或 failed，不再生成 AI 信息不足判断。

## 四张业务表

| 表 | 保存内容 | 保存时间 |
|---|---|---|
| processing_runs | 整轮状态、时间、配置快照、执行权、来源统计和总统计 | 开始登记，最后更新 |
| processing_errors | 所有阶段错误的时间、来源、条目定位、原因及重试次数 | 错误确认后独立提交 |
| news_items | 完整资讯主表：标题、URL、正文、摘要、作者、来源、排名、当前筛选结果和 AI 摘要等 | 最终事务 |
| collection_observations | 补充记录：运行关联、来源、排名及每轮处理结果；不保存旧正文 | 最终事务 |

来源统计用于区分“没取到数据”“有数据但全被排除”“请求失败”等情况，保存为 processing_runs.source_results 中的列表，无需单独来源统计表。source_failures 保存最终来源级失败摘要；详细、及时的错误保存在 processing_errors。

筛选结束后、最终入库前，按排除理由统计 `excluded` 条数，写入本轮 `summary.excluded_by_reason`，通过 `GET /runs/{run_id}` 查看。`excluded` 不逐条写资讯主表或采集观察记录，新运行的结果接口也不返回其逐条明细。其余解析有效的候选（kept、insufficient、failed）仍更新资讯主表和采集观察记录。解析失败的数据保存错误原因和来源位置，不保存整份原始 HTTP 响应。原始凭据和请求头不入库。

news_items 在各用户范围内保存当前完整资讯，同一范围内不同来源的相同 URL + 标题共用身份。正文、摘要等取最新非空内容，较旧执行结果不会覆盖更新的主表信息；来源字段标示最近一次观察，具体来源追踪见采集补充记录。采集补充记录通过 news_item_id 关联主表。URL 或标题变化会产生新身份，正文及排名变化不会改变身份。同一身份允许同轮多个来源或多轮采集记录，个人范围与系统范围互不覆盖。

查看和后续分析直接查询 news_items，使用 filter_status = 'kept' 取得当前保留资讯；load_news_item() 返回一条完整记录。load_collection_result() 仍只返回保留资讯；load_run() 同时返回所有候选的筛选结果和本轮统计。

错误定位：parse 使用来源原始列表从 1 开始的位置；流水线 filter 错误 key 为 source_filter，使用该来源解析有效列表从 1 开始的位置；enrich 使用从 0 开始的本轮统一列表编号，对应采集记录 position - 1。搜索查询内的解析错误另带查询序号 key。

最终事务将来源概览、资讯身份、全部候选及筛选结果、最终统计一起提交。任一步失败全部回滚，之前已独立提交的错误仍保留。processing_runs.collected_at 标识最终业务数据是否已提交，不再需要第二张采集批次表。来源为空时可以只有运行记录；全部正常排除也属于成功。

## 统计口径

- raw_count_known：已知原始条目数的合计；未知部分不当成 0，另列 raw_count_unknown_sources。
- examined_count：实际检查过的条目数。
- parse_valid_count：进入筛选的有效条目数，尚未按身份去重。
- parse_skipped_count：实际检查后被判无效的条目数。
- unexamined_count_known：已知因采集上限未检查的条目数。
- search_duplicate_count / search_limited_count：多个搜索查询合并时去掉的重复项和超限项。
- filter：保留、排除、信息不足、筛选失败的数量。
- enrich_failed_count：筛选保留但补字段失败的数量。
- excluded_by_reason：各排除理由对应的条数。关键词筛选按固定理由归类，合并仅空白不同的写法。
- stored_observations / stored_unique_identities：本轮实际保存的候选记录数及不同身份数。排除项只计入汇总；已存在并更新的身份也计入。
- kept_observations / kept_unique_identities：最终保留记录数和其中的不同身份数。
- error_records / errors_by_stage：错误记录数，不是失败资讯数。一次整批失败是一条错误；同一坏条目可以包含多个校验原因。

第四步只计算这些结果，不重新筛选，不复制前面保存的错误。补字段结果和最终保存数量在第五步后补入最终概览。

summary.execution 提供实际批次数、筛选峰值并发，以及首次开始筛选、采集全部完成、筛选全部完成的相对耗时。它们可用于检查采集和筛选是否确实重叠执行。

## 重复执行、取消和恢复

### 事件创建与刷新

复用已设置 `base_url` 和认证头的 `httpx.AsyncClient`。每次新操作分配一个 `run_id`，遇到传输异常或 HTTP 502、503、504 时自动用原请求重试一次。需要跨进程重试时，提交前保存本次操作的 ID 和参数。

```python
from uuid import UUID, uuid4
from src.event_client import EventClient
from src.schemas import EventCreate

events = EventClient(http)
creation = EventCreate(news_item_id=news_id, run_id=uuid4())
created = await events.create(creation)
refresh_id = uuid4()
result = await events.refresh(UUID(created["event_id"]), run_id=refresh_id)
```

直接调用 `POST /api/events` 或 `POST /api/events/{event_id}/refresh` 时，把同一次操作的 `run_id` 放进每次请求的 JSON。省略时服务端每次分配新 ID。用户主动发起下一次刷新时应换新 ID。

### 正文复用

`fetch_news_content` 的 `content_v2` 默认先查本人 SQL 资讯，按 URL 查询时优先取有正文的最新记录。未命中正文再查本次会话的 Redis 候选和证据快照。均无正文时才尝试授权来源。显式 `refresh=true` 可主动补取，同一调用中断后继续复用已保存的结果。

### 混合向量筛选与本机 URL 正文读取

Workflow 主题筛选使用 BGE-M3 ONNX-int8 同时计算稠密语义向量与稀疏 token 权重向量，分别缓存到 Redis（Key 含模型版本、`dense`/`sparse` 向量类型），按默认 `SEMANTIC_DENSE_WEIGHT=0.6`、`SEMANTIC_SPARSE_WEIGHT=0.4` 归一化融合；权重可通过环境变量或 `.env` 调整，两项都必须大于 0。默认校准阈值为 `0.48`，可在主题设置中调整，排除关键词仍生效；每个主题、小标题分别计分。模型文件放在 `.state/bge-m3/`（`model_quantized.onnx`、`tokenizer.json` 等，可从 Hugging Face `gpahal/bge-m3-onnx-int8` 获取）；缺失时仅回退到旧中文模型加词频稀疏向量。

用户 Workflow 的网页正文读取不再查询其他用户的缓存或 PostgreSQL 历史正文：按「当前用户 Redis 缓存（`owner_id + url_hash`，TTL 由 `CRAWL_USER_CONTENT_CACHE_TTL` 控制）→ 在线且已授权 `fetch_url` 的本机 Local Worker → 服务器公开网页回退（`CRAWL_LOCAL_FETCH_FALLBACK`，超时 `CRAWL_LOCAL_FETCH_TIMEOUT`）」顺序获取。Local Worker 启动时自动声明内置 `fetch_url` 公开读取能力，用户须在「信息源」页明确授权；读取前在本机再次校验 URL、DNS、逐跳重定向、超时、响应大小、内容类型和重定向次数，返回标题、URL、正文与元数据。需要登录的站点只会通过用户已授权的本地站点能力使用设备上的 OpenCLI 登录态。通过混合筛选的资讯才进入现有 Batch Writer 和 PostgreSQL 正式表。

### Agent 执行与恢复

新建 Agent 任务采用 Plan-and-Execute + DAG + ReAct + Reflection + Replanning。
Planner 提交任务描述、完成条件和依赖；Plan Manager 校验无环依赖，按计划顺序串行领取依赖已完成的任务。
ReAct 只为当前任务选择工具；提交的子任务结果必须经过下一次独立模型调用逐项复核，服务端核对条件覆盖、实际证据及引用后才标记完成。
复核未通过会返回执行阶段补证；任务受阻、新线索或计划不合理时可重规划剩余任务，已完成任务不可改写。
重规划和复核受 `AGENT_RUNTIME__MAX_REPLANS`、`AGENT_RUNTIME__MAX_REFLECTIONS` 限制，全部阶段共用原有轮数、Token、费用及截止时间预算。

迁移 `20261130_12` 将 DAG、任务状态、结果、复核与执行位置保存在 PostgreSQL 的 `analysis_sessions.plan_state` JSONB 检查点中；工具通过 `task_id` 关联子任务。
每次计划推进与模型决定、待执行工具和轮数在同一带执行权校验的事务内提交；追踪接口 `GET /api/runs/{run_id}/analysis/trace?kind=messages` 中的 `plan_checkpoint` 事件保留计划修订历史。
Redis 不保存计划，沿用现有消息队列和补采候选缓存用途。已有运行按原配置快照继续执行；新建 Agent 快照启用 `architecture=plan_execute`。
当前不并行执行子任务。Reflection 是单独的模型复核与服务端证据校验，不保证来源真实或语义判断一定正确；真实模型联调仍需验证。

相同 run_id 的已提交结果直接读回，包括完整保存的失败结果；不重新请求来源和模型。相同批次正在执行时拒绝第二次领取。

执行权有有效期和心跳，每次错误写入、最终提交、状态更新都校验版本。过期后可以重新领取，旧执行者不能提交。取消会持久化状态并使旧执行版本失效。

尚未最终提交而失败的批次，可用原 run_id 重试，并沿用原业务配置快照；Agent 同时沿用其提示词快照。凭据和模型连接地址不写入快照，使用当前安全配置；NewsNow 请求头也不写入快照。

正常数据留在内存，所以中断后未提交的正常数据需要重新采集和筛选；本版不做逐条进度恢复。已经完整提交的 partial 结果不会自动重筛失败条目，新一轮处理使用新 run_id。

## 数据库初始化与范围

迁移 20261120_05 建立四张业务表，20261120_06 补齐分析字段与索引，20261120_07 增加 queued 状态及 task_outbox 投递表。API 启动时自动应用迁移，`uv run alembic upgrade head` 可用于手动迁移已有数据库。`alembic_version` 是版本管理表。

当前默认业务库 interetread 已与项目适配：news_items 保存完整资讯供查看和分析直接读取；collection_observations 保存每次来源、排名及处理结果等补充信息；processing_runs 与 processing_errors 的结构保持不变。正文保留最新非空值，不再逐轮保存旧正文。

本次验证产生的四条候选及一条运行记录已清空。旧迁移脚本、测试目录和验证数据已删除，不创建备份。代码可以通过 python -m compileall src migrations 检查语法。

真实模型和需要登录的 OpenCLI 平台尚未实际联调。Agent Loop 已用模拟模型和隔离 PostgreSQL 验证；尚未进行真实模型联调。已提供 HTML 报告；通知和定时业务调度尚未实现。


## 面向分析的字段口径

四张表职责不变，processing_runs 与 processing_errors 结构不变。两个资讯表的每个字段都有数据库注释。

- news_items.content_length：数据库自动计算的当前正文字符数，不需要采集器或 AI 填写。0 表示没有正文；可结合 source_excerpt 区分只有标题、只有摘要和有正文。非零也不保证取得全文。
- collection_observations.observed_at：本次来源数据开始统一解析的 UTC 时间，不是整个运行最终提交的时间。同一来源响应的条目使用同一时间；一个来源多次搜索响应可以有不同时间。
- news_items.first_seen_at / last_seen_at：按观察时间取最早和最晚值。较晚提交的旧响应不会覆盖较新来源元数据；正文等仍保留最新非空值。
- collection_observations.content_hash：本次来源正文归一空白后的 SHA256。只比较同一 news_item_id、同一 source_id 的非空指纹；不同说明采到的正文文字不同，不能据此还原旧正文，也不能断言原网页已修改。无正文时为空，不能据此判断内容变化。
- rank 是来源内部排名，source_position 是原始列表位置；只有 rank 适合比较同一来源的排名变化，不同来源的排名不能直接比较。
- source_excerpt / version_summary 是来源信息，ai_summary 是模型判断。未提供的发布时间、更新时间、作者或排名保持空值，不能用采集时间或 0 冒充。

旧采集记录没有准确观察时间或历史正文指纹时保持为空，不根据当前正文伪造历史。正文指纹不参与去重；资讯身份仍只由 URL + 标题生成。
时间、筛选状态与发布时间、同一资讯同一来源的观察历史分别建立索引。主题分布可以统计 tags；AI 趋势、热度结论需要进一步分析，字段本身不生成热度分数。

## 统一模型接口与个人 API 凭据

请求和响应通过成对的协议适配器统一；服务器维护模型目录，用户分别保存分析和搜索 Key。配置、部署、接口、恢复兼容边界及验证说明见 [统一模型接入](docs/llm.md)。
