# InterestRead 配置归属与持久化

NewsNow、RSS/Atom/JSON Feed 和 OpenCLI 共用 `src/news/models.py` 的 `NewsItem`。字段关系集中在 `src/sources/mapping.py`：OpenCLI 每个平台在 `OPENCLI_MAPPINGS` 中维护一张明确的映射表，同平台各命令共用，随后统一转换和校验；不使用通用别名推断。新增平台先添加映射表，未配置的平台明确报错。旧配置和任务快照的 `fields`、`url_template`、`title_limit` 覆盖仍有效。

数据库迁移版本为 `20261220_39`。本文件记录配置项、存储位置和修改入口，不保存真实值。个人操作不会回写共享 YAML 或 .env。

AI 可围绕单个事件执行普通 Agent 调查；综合调查自主选择工具，不强制先查库，工具结果直接交给 AI。Workflow 统一使用多信号关键词相关性筛选（词元覆盖 + 字段权重 + 邻接度 + 完整短语奖励），不再加载本地 BGE-M3 向量模型；分类沿用搜索查询来源，排除词优先，不补正文。正常筛选排除、解析跳过和空结果不计入处理错误。持续追踪功能及其数据表已删除，历史任务和报告保留。

Workflow 的前处理在边采集、边筛选、边入库的流式管道中完成，不调用 LLM：URL 安全校验与本轮 URL 去重后做基础过滤与排除词，再对有明确主题/关键词的任务做多信号关键词相关性筛选（只读来源自带的标题和来源摘要，不用 `fetch_url` 补字段），然后按来源/分类配额、按规范化 URL 走数据库唯一索引精确去重并入库。同一规范化 URL 只保留一条并更新原记录；不同 URL 即使标题、摘要相同也分别保留，不再做 SimHash 近似去重。新闻表不保存正文。

筛选引擎只做本地词法计算：中文切重叠二元词元，英文/数字按整词小写化；关键词空白分隔的多个词是 AND（逐词过覆盖率门槛），多个关键词是 OR，排除词优先。对每条「标题 + 来源摘要」按四路信号计算 0–1 分：覆盖率（中文长词允许部分二元词元覆盖，英文整词必须命中）、字段权重（命中标题 1.0、只在来源摘要 0.8）、邻接度（查询词元在标题或摘要中连续出现的最大段占查询词元的比例）、完整短语（0/1）。空格分隔的多词规则还要求全部查询词元在标题或摘要的同一邻近窗口内（窗口上限为 8×查询词元数，至少 24 个词元），否则按未命中处理，防止长文里把分散的词拼成假命中。综合分 = 0.45×覆盖率 + 0.30×字段权重 + 0.20×邻接度 + 0.05×完整短语。覆盖率门槛 `keyword_min_coverage`（默认 0.6）和最低分 `keyword_min_score`（默认 0.72）可在 `config/filter.yaml` 或 `FILTER_KEYWORD_MIN_COVERAGE` / `FILTER_KEYWORD_MIN_SCORE` 配置，新建任务快照保存生效值；旧快照里的已移除向量字段在恢复时忽略。通过门槛且综合分达标才归入该小标题（同一资讯可命中多个）；OpenCLI 搜索结果只检查发起该查询的小标题，NewsNow/Feed 检查全部小标题；关键词同时会用于生成平台搜索词。匹配忽略大小写、全半角和空白，不调用模型、不联网、不做 BM25、不读取页面或正文；缺标题直接淘汰，缺摘要但标题命中仍保留。任务进度与诊断区分三个指标：筛选淘汰数（正常业务过滤未保留的资讯数）、处理异常数（非整源的程序执行失败记录数）、整源失败数（整源采集失败的来源数）；错误明细总数单独保留。入选资讯按最多 100 条或 1 秒（先到者）批量写入。

有收录目标的 Workflow 使用动态管道水位：主题目标 T 的高水位 = 3T、低水位 = floor(1.5T)，在途总量（In-flight）包含等待解析、正在解析、等待入库、正在入库全部阶段。达到高水位暂停新采集，下游继续处理，降到低水位才恢复；固定窗口与旧任务队列水位已删除，只有显式同时配置 `TASK_QUEUE_HIGH_WATERMARK`/`TASK_QUEUE_LOW_WATERMARK` 才启用队列背压。小标题有效资讯配额按 `max_items` 均分，余数按小标题顺序各加 1；每轮每个未满小标题只选一个可用关键词，下一轮切换下一个。每个（来源,关键词）的最终有效入库上限 m 由最终目标动态计算：设小标题有效资讯配额为 Q、该小标题关键词数为 K，则 m = ceil(Q / K)；每页固定取 p 条（默认 5，可用 `keyword_page_size` 覆盖）；预计页数 n = ceil(m / p) 仅作展示参考，不是停止翻页的依据。`keyword_source_limit` 默认留空，仅用于显式覆盖最终有效上限；`keyword_page_size` 默认留空即 5。支持 OpenCLI 原生 `page`/`offset`/`start` 分页的来源每轮用分页参数取 p 条并记录页码进度，持续翻页直到真正有效入库达到 m 或来源耗尽（空页/全重复页）；不支持分页的来源首次轮到该关键词时一次性取回来源可返回的全部结果（最多 100 条）临时缓存到 Redis（按运行、来源、关键词隔离，TTL 1 小时），随后每轮从缓存消费 p 条，直到有效入库达到 m 或缓存耗尽，不重复搜索。原始抓取条数、候选条数、页面条数都不计入 m；m 只统计去重、关键词相关性筛选通过并最终成功入库的资讯，不能用原始条数或页面不足 p 条提前宣称达标。小标题达到配额或全部关键词耗尽后停止，其他小标题继续；允许最终不足目标。主题达到目标后停止新采集，剩余在途条目会被最终配额截断。参数可用 `CRAWL_` 环境变量或 `config/crawl.yaml` 覆盖。

## 个人设置

| 内容 | 持久化位置 | 如何修改 |
| --- | --- | --- |
| 默认模式、包含及排除关键词、通知邮箱 | PostgreSQL `user_preferences.preferences` 中的 `default_task_type`、`keyword`、`notification_email` | 通用设置（默认模式、通知邮箱）；Workflow 采集设置（关键词） |
| NewsNow、Feed、OpenCLI 搜索的 Workflow 勾选 | 同一行的 `source_ids`，三类共用一个 ID 列表 | Workflow → 采集设置 → 采集来源 |
| 自定义 Feed 名称、公开地址、验证时间 | `user_feeds`，按 `user_id` 隔离 | Workflow → 采集设置 → 采集来源 → Feed，先拉取并解析，验证成功才保存。删除会移除对应勾选 |
| 个人设备、持久客户端身份、令牌摘要、上报能力、已授权能力、登录状态枚举、检查时间、最近连接时间 | `user_devices`，按用户和设备隔离；一次性配对请求在 `device_pairings` | 本机设备。本机客户端自动发起配对，使用已登录网页会话一次性确认，同一 client_id 重连复用设备主键并安全合并同名历史重复设备 |
| 个人分析 Key、联网搜索 Key | `user_credentials`，按用户、用途和服务商分别加密 | API 密钥。两个用途独立，不互相借用，不回退服务器 Key |
| 账户、密码哈希、已验证的恢复邮箱 | `users` | 账户安全。恢复邮箱和通知邮箱用途不同 |
| 账户角色、停用状态、个别账户的并发与每日额度 | `users`，由管理员维护 | 管理权限由服务器终端管理，后台可调整状态和额度。未覆盖的额度采用系统值 |
| 已删除任务的冻结报告 | `report_archives`，按原任务 ID 与用户归属保存脱敏离线 HTML | 删除任务时由既有报告渲染器生成；原 `/api/runs/{run_id}/report` 按归属继续可读 |

`GET /api/me/settings` 返回本人配置、默认值、生效值、来源和设备目录及安全的系统摘要；来源统一返回在线/离线、登录状态与可用性，不再分区展示。`PUT /api/me/preferences` 整体替换个人偏好，调用方应保留仍需使用的其他字段。Feed 另有 `/api/me/feeds`；设备配对使用 `/api/device/pair/start|approve|claim`，设备领取与回传使用 `/api/device/exchange`，设备令牌只保存摘要。用户归属来自认证会话。

新账户使用 Agent 模式、空关键词、空通知邮箱。创建时若知乎热榜可用，将其 ID 写入该账户的初始选择。保留老账户已有值。以后主动清空或重置来源不会自动选回知乎。个人 Workflow 必须有至少一个可用来源。

## 全局设置

| 位置 | 管理内容 |
| --- | --- |
| 服务端环境或根目录 `.env` | PostgreSQL、Redis、系统 API 密钥、个人凭据加密主密钥、SMTP 发件服务、注册总开关、认证与会话、默认额度和限流、队列与投递策略、诊断追踪开关和端点、用户正文缓存 TTL 与本机读取超时/回退。字段见 [.env.example](../.env.example) |
| `config/crawl.yaml` | NewsNow 接口、公共热榜和默认 Feed 目录、全局及分组开关、并发、超时、重试、响应大小限制，以及单来源/单分类公平配额和采集→筛选在途量控制。OpenCLI 搜索由本机设备自动发现并授权，不再配置旧静态平台目录。示例见 [crawl.example.yaml](../config/crawl.example.yaml) |
| `config/filter.yaml` | 平台查询拆分限制，以及可选的 `keyword_min_coverage`、`keyword_min_score` 两个关键词相关性阈值；不存个人关键词 |
| `config/llm.yaml` | 允许的模型、服务商、协议、端点、联网搜索能力。缺省时读取 `llm.example.yaml` |
| `config/agent.yaml`、`config/prompts/` | 默认分析模型、运行与上下文预算、工具限制、重试、阶段提示词 |
| `config/registration.json` | 管理员暂停或恢复注册的部署级状态，仍受 `API_REGISTRATION_ENABLED` 总开关限制 |
| `config/report_policy.json` | 报告评估标准和展示限制 |
| `compose.tracing.yaml`、`config/tracing/` | 可选的追踪基础设施 |

采集、筛选限制与 Agent 设置中可由环境覆盖的字段，按进程环境、`.env`、对应 YAML、代码默认值的顺序取值。修改服务端文件后重启相关进程。真实配置文件和密钥不纳入 Git。更换主密钥之前须安排旧凭据迁移，否则已有密文可能无法读取。

## 选择、授权与运行数据

Agent 调查结束后可在详情页连续追问，接口为 `POST /api/runs/{run_id}/analysis/questions`，请求包含 `question` 与客户端生成的 UUID `request_id`。同一请求重试返回同一任务；每轮只允许一个后继，并发追问返回 409。每次追问保留原报告，继承此前证据、工作记忆和累计用量，沿用原调查范围及模型快照，所有读取均校验账户归属。

`context.trim_threshold_tokens=64000` 是当前请求上下文的压缩触发线，不是累计消耗上限。不限制整个事件的提问次数或累计模型调用次数；累计 Token 用量仅作统计，压缩、恢复和新追问都不清零。`runtime.token_budget=null` 默认关闭硬预算，显式配置时仅限制当前回答的消耗，追问独立计数。`runtime.max_turns=24`、`runtime.recursion_limit=48` 及 900 秒超时保护单次自动运行；递归计数包括重试和压缩，同一回答恢复时不重置。当前自有 AgentLoop 在预算事务中执行防护，不依赖 LangGraph 默认值。旧策略会话发起追问时迁移到新的上下文阈值策略。参数可用 `AGENT_RUNTIME__*` / `AGENT_CONTEXT__*` 覆盖。

每次模型请求前执行上下文裁剪，将系统提示、阶段状态、工具声明和输出 schema 的空间计算在内，并为模型输出预留窗口。没有可靠 tokenizer 时使用 UTF-8 字节作为保守 token 上界，这不等于供应商精确计费；模型窗口或字符限制更小时会提前压缩。达到阈值后优先精确去重、按问题和证据价值评分，再将有用的旧消息分段送给 LLM，滚动携带摘要。目标是把可压缩部分降到剩余上下文空间的一半，留出后续增量。每个裁剪节点最多四次压缩调用，`context.summary_max_chars=2000` 控制工作笔记长度；未覆盖的历史仍在 SQL 中保留并记录部分压缩事件。压缩失败或可选硬预算不足时使用有界原文摘录和任务状态，生成摘要不作为引用证据。压缩消耗也计入累计 Token 统计，以及单次回答的递归防护计数。

运行上下文、state 快照和追问种子存于 Redis 的 `interetread:agent:{session_id}:*` 键，TTL 对齐会话保留期，Lua 版本检查阻止旧执行者覆盖新 checkpoint。默认复用 `REDIS_URL`；独立集群设置 `AGENT_CHECKPOINT_REDIS_URL=redis://集群入口:6379/0` 与 `AGENT_CHECKPOINT_CLUSTER=true`，`AGENT_CHECKPOINT_TIMEOUT=5` 控制连接及读写超时。集群键使用相同 hash tag，队列继续使用原连接。连接配置不进入任务快照。Redis 应配置持久化与备份；不可用时停止新增模型请求和追问，不降级为本地内存。PostgreSQL 保留执行权、用量、证据、原始消息和报告；已启动会话或未启动追问的缓存丢失时，都可从同一账户的 SQL 记录重建。原始对话不因工作记忆压缩而删除，仍按 `trace_retention_days`（默认 30 天）清理到期明细；父会话已删除或过期时恢复明确报错，绝不清空用量重开。

- **Workflow** 按本次请求、个人偏好、应用中性值的顺序解析模式、来源和关键词。新建任务不传 `source_ids` 时沿用个人设置中当前可执行的来源，暂时不可用的已选来源自动跳过，新建任务界面无需再次勾选来源。NewsNow 拉取热榜，Feed 拉取订阅内容，OpenCLI 运行已授权的只读 `search` 命令。选择搜索能力时需要包含关键词。
- **Agent** 使用当前账户可访问的已启用来源，不继承 Workflow 勾选和关键词。添加个人 Feed 后，即便未勾选 Workflow，Agent 也可以使用它。设备发现、设备授权和 Workflow 勾选是三个不同操作。联网搜索是 Agent 的独立能力。
- **设备本地** 保存 OpenCLI 安装、浏览器配置和平台登录状态。`./start` 在当前 WSL/Linux 环境中自动检测并读取本机 OpenCLI 目录；本机客户端首次运行生成并持久化稳定 client_id，自动打开带一次性密钥的已登录网页配对页，确认后由本地客户端领取设备凭证并原子保存到 `~/.config/interestread/device.json`（目录 0700、文件 0600，可用 `INTERESTREAD_DEVICE_FILE` 覆盖），服务器只保存令牌摘要。后续启动自动认证同步；平台登录态始终留在设备上。`./start --no-opencli` 可以跳过检测。不同电脑部署时请在实际安装 OpenCLI 的电脑上运行 `uv run python -m src.runtime.local_worker https://你的服务域名`。

Local Worker 只用独立设备 token 调用 `/api/device/exchange`。默认并发槽位为内置 HTTP（`fetch_url` 与 `http_collect`）8 个、OpenCLI 搜索 2 个。可通过 `INTERESTREAD_DEVICE_TOKEN` 提供已绑定设备的 token；显式 token 失效时直接报错，不回退账户配对。OpenCLI 轮询使用 persistent 会话，同设备同站点串行、不同站点最多 2 路并行；登录状态、Bridge 和命令目录检测保留。标签页故障只释放当前站点 adapter 会话后重试一次；平台故障刷新该平台状态；Bridge 断连每次等待 10 秒，再只读本地连接状态，最多两次，仍不可用则在本次任务中停用此来源。已停用状态随轮询检查点保留，新任务独立。设备请求有效期包含恢复预算。
- **单次任务** 可选服务端允许的分析服务商及模型。任务使用 `processing_runs.config_snapshot` 冻结本次设置与协议，后续修改个人偏好不会重写旧快照。可识别的个人 Feed 地址属于来源快照的一部分，只能提交公开、无密钥地址。已撤销的设备权限不能靠旧快照恢复。
- **运行记录** 包括设备请求及结果 `device_jobs`、会话 `user_sessions`、验证码摘要 `account_codes`、审计 `admin_actions`、任务投递和分析检查点。`processing_errors` 只保留业务阶段、来源、发生时间、尝试/错误计数和 `trace_id`；技术异常、堆栈、代码位置、调用链与阶段耗时统一进入 Trace。Log 仅保存简略运行事件，Redis 保存临时缓存、去重及连接状态。删除任务先撤销活动任务执行权，再清理错误、检查点、Outbox、设备请求和任务专属候选缓存，保留资讯与已冻结报告。Redis 用于队列、限速和临时缓存，不承担个人偏好或任务最终状态的持久化。
- **范围限制** 当前支持手动发起 Workflow。填写通知邮箱后，Workflow 和 AI 调查结束时由后台通过服务器 SMTP 投递通知。账户找回邮件使用独立的恢复邮箱。平台能力是否可用还取决于本机登录状态、参数和输出格式。

## 资讯保留、设备与本机测试

上下文的低成本微压缩、可回读的工具结果归档、`compact_context` 主动压缩和溢出恢复的具体顺序见 [上下文工程](context-engineering.md)。`keep_recent_tool_results` 与 `micro_compact_min_chars` 可在 `config/agent.yaml` 的 `context` 下调整；归档使用 Redis，同一事件内按账户授权回读，不产生本地 transcript 文件。

- 服务端环境变量或 `.env` 控制全局保留策略。按最后采集时间满 `NEWS_ARCHIVE_DAYS=30` 天归档，满 `NEWS_EXPIRE_DAYS=90` 天过期。过期天数必须大于归档天数。重新采集会更新最后采集时间。
- 完整正文只存 Redis，按 `user_content_cache_ttl` 到期；不再复用历史数据库正文，旧 `history_min_content_chars` 参数不再使用。`news_items` 仍保存 `title`、`url`、`normalized_url`、`source_id`、`source_excerpt`（来源摘要）、`ai_summary`（AI 摘要）、`published_at`（来源发布时间，未知为空）、`first_seen_at`/`last_seen_at`（本站首次/最近采集时间）、`tags`、筛选状态与原因、`last_run_id`、`source_details`（作者、排名、版本等来源详情）及 `purged_at`；`collection_observations` 按轮次保留 `ai_summary`、摘要与来源详情，不保存正文。
- `NEWS_CLEANUP_ENABLED=true` 时，后台按批清理过期摘要和摘录，保留标题、链接、来源、时间与观察记录。报告引用受保护，执行中账户暂缓清理。设为 `false` 关闭清理。
- 设备每 90 秒同步登录状态，执行前复查。信息源页在来源卡片中统一展示可用与不可用项；只有明确无需登录(`public`)、已登录(`logged_in`)且存在 OpenCLI 字段映射的搜索来源可用。未登录、登录状态未知、检测失败、没有字段映射的平台或设备离线时置灰，不再用「访客可试」兜底。经网页会话配对的设备自动授权其发现的能力，临时离线保留已保存选择和授权，恢复连接后自动生效。服务器只接收状态枚举，登录失效不会自动撤权。
- 仅在可信单机测试时设置 `API_LOCAL_ADMIN_TEST=true`，用 `./start` 启动后访问 `/admin`，自动登录唯一启用的管理员。独立测试会话有效期 30 分钟。本机程序也可能取得管理权限，禁止转发端口。正式部署设置 `API_LOCAL_ADMIN_TEST=false`、`API_PUBLIC_MODE=true`，普通登录页隐藏后台入口，管理员仍在 `/admin/login` 使用账户密码登录。

## 启动与排查

在 WSL/Linux 项目根目录运行 `./start`，详细选项见 [README](../README.md)。启动器不修改账户配置，也不安装或停止数据库、Redis、追踪服务。API 启动时执行数据库迁移。访问 `/health/ready` 检查 API 和数据库；该端点不证明 Celery、投递器或设备已经就绪。任务持续排队时检查 Celery 与投递器日志，并确认各进程使用同一数据库、Redis 和 `TASK_QUEUE_NAME`。

个人值错误时先核对 `/api/me/settings` 中的 `preferences`、`effective`、`origins`。能力缺失时再核对 `sources`、`devices` 和服务端开关。旧部署使用 `migrate-personal-settings` 和 `migrate-ai-credentials` 指定目标账户迁移，先检查冲突，不向新用户复制原配置。

SQL 管业务，Trace 管诊断，Log 管运行事件，Redis 管临时状态。前端任务和设备页通过 `trace_id` 查询 Trace，服务端先校验账户归属。`TRACING_ENDPOINT` 为 OTLP/HTTP 接收地址，`TRACING_QUERY_ENDPOINT` 为 Jaeger 查询地址（默认 `http://127.0.0.1:16686`）。Trace 暂不可用时，脱敏后的诊断原子写入 `.state/traces/`（`TRACING_SPOOL_DIR` 可覆盖），服务端每 30 秒重试；`TRACING_ENABLED=false` 只暂停远程投递，仍保留本地待报数据。设备使用独立队列，通过设备 token 补报，收到接收确认后才删除本地记录；诊断故障不阻断采集和任务回传。Trace 明确拒绝的批次保留在本地 `rejected` 队列，停止自动重投，排查后可重新投递。

迁移 `20261218_36` 先把已有 SQL 技术详情送入 Trace，再删除旧字段。Trace 正常时等待接收确认；Trace 服务未启动时原子写入 `.state/traces/` 本地待投递队列，不阻断应用启动，服务恢复后自动补报。Collector 关闭进程内异步发送队列，接收确认等待 Jaeger 写入。部署时建议先启动现有 `compose.tracing.yaml` 追踪服务。回退旧表结构只恢复 Trace 引用，不把详情复制回 SQL。

迁移 `20261218_37` 删除 `news_items.simhash`，不再保存或比较标题摘要指纹。旧任务快照和旧 `filter.yaml` 中的 SimHash 参数读取时忽略；去重只保留规范化 URL 精确匹配。

迁移 `20261218_38` 删除已停用的持续追踪 `event_news`、`events` 表；相关 API、Agent 事件工具和前端事件页一并移除。
