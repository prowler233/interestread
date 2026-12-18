# InterestRead 配置归属与持久化

数据库迁移版本为 `20261216_32`。本文件记录配置项、存储位置和修改入口，不保存真实值。个人操作不会回写共享 YAML 或 .env。

AI 可围绕单个事件执行普通 Agent 调查；综合调查自主选择工具，不强制先查库，工具结果直接交给 AI。Workflow 的搜索来源和热榜/Feed 都按标题与来源摘要做本地 BGE-M3 语义筛选：稠密向量与稀疏词权重向量按权重融合后与小标题语义描述匹配，不再使用关键词覆盖闸门或 BM25。分类沿用搜索查询来源，排除词优先，不补正文。正常筛选排除、解析跳过和空结果不计入处理错误。持续追踪已停用，已有记录和报告保留。

Workflow 的前处理在边采集、边筛选、边入库的流式管道中完成，不调用 LLM：URL 安全校验与本轮 URL 去重后，只有标题或来源摘要缺失的候选才通过当前用户本机的 `fetch_url` 能力读取一次 URL 元数据补字段（已有字段不覆盖，不把页面正文入库；补全失败保留原数据并记录错误）。随后做基础过滤与排除词、按规范化 URL 走数据库唯一索引精确去重，再对有明确主题/关键词的任务做本地 BGE-M3 稠密+稀疏语义筛选，最后用标题+摘要的 64 位 SimHash 与近期（`simhash_window_days`、`simhash_recent_limit`）同来源指纹比较，汉明距离不超过 `simhash_max_distance` 才判近似重复；不同来源的相似报道保留。新闻表保存 `simhash`，不保存正文。

本地 BGE-M3 是自带能力，不是可选开关：有明确主题时，用本机模型（`embedding_model_path`、`embedding_tokenizer_path`，默认 `.state/bge-m3/`）一次前向同时生成标题+来源摘要和每个小标题的「主题 / 小标题」文本的稠密向量和稀疏词权重向量，关键词不参与查询侧向量。候选的稠密余弦先线性映射到 `[0,1]`，再与稀疏余弦按 `hybrid_dense_weight`（默认 0.6）、`hybrid_sparse_weight`（默认 0.4）融合；融合分达到 `hybrid_threshold`（默认 0.56），或稠密余弦达到 `hybrid_dense_threshold`（默认 0.5）即归入该小标题，否则标记 `语义相似度不足`。第二条稠密兜底保证稀疏无共同词元时不会误删高置信的跨语言匹配。搜索来源只匹配其命中的查询所属小标题。个人设置可以覆盖服务器 `hybrid_threshold` 的默认值，新建任务保存当时的生效值。任务进度与诊断区分三个指标：筛选淘汰数（正常业务过滤未保留的资讯数）、处理异常数（非整源的程序执行失败记录数）、整源失败数（整源采集失败的来源数）；错误明细总数单独保留。不联网、不调用外部 API；模型缺失或推理失败时任务明确失败，不回退关键词/BM25。

有收录目标的 Workflow 使用动态管道水位：主题目标 T 的高水位 = 3T、低水位 = floor(1.5T)，在途总量（In-flight）包含等待解析、正在解析、等待 Embedding、正在 Embedding、等待入库、正在入库全部阶段。达到高水位暂停新采集，下游继续处理，降到低水位才恢复；旧 `filter_window` 固定窗口不再参与调度，旧固定 1000/500 任务队列水位默认取消，只有显式同时配置 `TASK_QUEUE_HIGH_WATERMARK`/`TASK_QUEUE_LOW_WATERMARK` 才保留旧任务队列背压。小标题有效资讯配额按 `max_items` 均分，余数按小标题顺序各加 1；每轮每个未满小标题只选一个可用关键词，下一轮切换下一个。每个（来源,关键词）的最终有效入库上限 m 由最终目标动态计算：设小标题有效资讯配额为 Q、该小标题关键词数为 K，则 m = ceil(Q / K)；每页固定取 p 条（默认 5，可用 `keyword_page_size` 覆盖）；预计页数 n = ceil(m / p) 仅作展示参考，不是停止翻页的依据。`keyword_source_limit` 默认留空，仅用于显式覆盖最终有效上限；`keyword_page_size` 默认留空即 5。支持 OpenCLI 原生 `page`/`offset`/`start` 分页的来源每轮用分页参数取 p 条并记录页码进度，持续翻页直到真正有效入库达到 m 或来源耗尽（空页/全重复页）；不支持分页的来源首次轮到该关键词时一次性取回来源可返回的全部结果（最多 100 条）临时缓存到 Redis（按运行、来源、关键词隔离，TTL 1 小时），随后每轮从缓存消费 p 条，直到有效入库达到 m 或缓存耗尽，不重复搜索。原始抓取条数、候选条数、页面条数都不计入 m；m 只统计去重、语义筛选通过并最终成功入库的资讯，不能用原始条数或页面不足 p 条提前宣称达标。小标题达到配额或全部关键词耗尽后停止，其他小标题继续；允许最终不足目标。主题达到目标后停止新采集，剩余在途条目会被最终配额截断。参数可用 `CRAWL_` 环境变量或 `config/crawl.yaml` 覆盖；旧任务快照的 `scan_budget_ratio`、`min_scan_budget` 已废弃并在恢复时忽略。

## 个人设置

| 内容 | 持久化位置 | 如何修改 |
| --- | --- | --- |
| 默认模式、包含及排除关键词、BGE-M3 阈值、通知邮箱 | PostgreSQL `user_preferences.preferences` 中的 `default_task_type`、`keyword`、`hybrid_threshold`、`notification_email` | 个人设置 |
| NewsNow、Feed、OpenCLI 的 Workflow 勾选 | 同一行的 `source_ids`，三类共用一个 ID 列表 | 信息源 → 保存选择 |
| 自定义 Feed 名称、公开地址、验证时间 | `user_feeds`，按 `user_id` 隔离 | 信息源 → Feed，先拉取并解析，验证成功才保存。删除会移除对应勾选 |
| 个人设备、持久客户端身份、令牌摘要、上报能力、已授权能力、登录状态枚举、检查时间、最近连接时间 | `user_devices`，按用户和设备隔离；一次性配对请求在 `device_pairings` | 信息源 → OpenCLI。本机客户端自动发起配对，使用已登录网页会话一次性确认，同一 client_id 重连复用设备主键并安全合并同名历史重复设备 |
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
| `config/crawl.yaml` | NewsNow 接口、公共热榜和默认 Feed 目录、全局及分组开关、并发、超时、重试、响应大小限制，以及单来源/单分类公平配额和采集→筛选在途窗口。静态 OpenCLI 命令和网页读取白名单只供系统范围使用。示例见 [crawl.example.yaml](../config/crawl.example.yaml) |
| `config/filter.yaml` | 平台查询拆分限制，以及可选的 `simhash_max_distance`、`simhash_window_days`、`simhash_recent_limit`、`embedding_*`、`hybrid_threshold`、`hybrid_dense_weight`、`hybrid_sparse_weight`；不存个人关键词 |
| `config/llm.yaml` | 允许的模型、服务商、协议、端点、联网搜索能力。缺省时读取 `llm.example.yaml` |
| `config/agent.yaml`、`config/prompts/` | 默认分析模型、运行与上下文预算、工具限制、重试、阶段提示词 |
| `config/registration.json` | 管理员暂停或恢复注册的部署级状态，仍受 `API_REGISTRATION_ENABLED` 总开关限制 |
| `config/report_policy.json` | 报告评估标准和展示限制 |
| `compose.tracing.yaml`、`config/tracing/` | 可选的追踪基础设施 |

采集、筛选限制与 Agent 设置中可由环境覆盖的字段，按进程环境、`.env`、对应 YAML、代码默认值的顺序取值。修改服务端文件后重启相关进程。真实配置文件和密钥不纳入 Git。更换主密钥之前须安排旧凭据迁移，否则已有密文可能无法读取。

## 选择、授权与运行数据

- **Workflow** 按本次请求、个人偏好、应用中性值的顺序解析模式、来源和关键词。新建任务不传 `source_ids` 时沿用个人设置中当前可执行的来源，暂时不可用的已选来源自动跳过，新建任务界面无需再次勾选来源。NewsNow 拉取热榜，Feed 拉取订阅内容，OpenCLI 运行已授权的榜单或搜索。选择搜索能力时需要包含关键词。
- **Agent** 使用当前账户可访问的已启用来源，不继承 Workflow 勾选和关键词。添加个人 Feed 后，即便未勾选 Workflow，Agent 也可以使用它。设备发现、设备授权和 Workflow 勾选是三个不同操作。联网搜索是 Agent 的独立能力。
- **设备本地** 保存 OpenCLI 安装、浏览器配置和平台登录状态。`./start` 在当前 WSL/Linux 环境中自动检测并读取本机 OpenCLI 目录；本机客户端首次运行生成并持久化稳定 client_id，自动打开带一次性密钥的已登录网页配对页，确认后由本地客户端领取设备凭证并原子保存到 `~/.config/interestread/device.json`（目录 0700、文件 0600，可用 `INTERESTREAD_DEVICE_FILE` 覆盖），服务器只保存令牌摘要。后续启动自动认证同步；平台登录态始终留在设备上。`./start --no-opencli` 可以跳过检测。不同电脑部署时请在实际安装 OpenCLI 的电脑上运行 `uv run python -m src.local_worker https://你的服务域名`。
- **单次任务** 可选服务端允许的分析服务商及模型。任务使用 `processing_runs.config_snapshot` 冻结本次设置与协议，后续修改个人偏好不会重写旧快照。可识别的个人 Feed 地址属于来源快照的一部分，只能提交公开、无密钥地址。已撤销的设备权限不能靠旧快照恢复。
- **运行记录** 包括设备请求及结果 `device_jobs`、会话 `user_sessions`、验证码摘要 `account_codes`、审计 `admin_actions`、任务投递和分析检查点。`processing_errors` 只保留 `run_id`、`occurred_at`、`stage`、`error_type`、`reason` 五字段；完整异常诊断由 Trace 和持久化日志按职责承担。删除任务先撤销活动任务执行权，再清理错误、检查点、Outbox、设备请求和任务专属候选缓存，保留资讯、事件与已冻结报告。Redis 用于队列、限速和临时缓存，不承担个人偏好或任务最终状态的持久化。
- **范围限制** 当前支持手动发起 Workflow。填写通知邮箱后，Workflow 和 AI 调查结束时由后台通过服务器 SMTP 投递通知。账户找回邮件使用独立的恢复邮箱。平台能力是否可用还取决于本机登录状态、参数和输出格式。

## 资讯保留、设备与本机测试

- 服务端环境变量或 `.env` 控制全局保留策略。按最后采集时间满 `NEWS_ARCHIVE_DAYS=30` 天归档，满 `NEWS_EXPIRE_DAYS=90` 天过期。过期天数必须大于归档天数。重新采集会更新最后采集时间。
- 完整正文只存 Redis，按 `user_content_cache_ttl` 到期；不再复用 PostgreSQL / MySQL 历史正文，旧 `history_min_content_chars` 参数不再使用。数据库保留来源详情和报告必要引用片段。
- `NEWS_CLEANUP_ENABLED=true` 时，后台按批清理过期摘要和摘录，保留标题、链接、来源、时间与观察记录。事件种子、事件关联资讯和报告引用受保护，执行中账户暂缓清理。设为 `false` 关闭清理。
- 设备每 90 秒同步登录状态，执行前复查。信息源页在来源卡片中统一展示可用与不可用项；未登录时可以用访客身份执行已授权的只读命令，结果由平台提供。平台明确要求登录、设备离线或状态不可确认时置灰。经网页会话配对的设备自动授权其发现的能力，临时离线保留已保存选择和授权，恢复连接后自动生效。缺少登录适配器时只开放明确不依赖浏览器的只读命令，仍可能受平台访问限制。服务器只接收状态枚举，登录失效不会自动撤权。
- 仅在可信单机测试时设置 `API_LOCAL_ADMIN_TEST=true`，用 `./start` 启动后访问 `/admin`，自动登录唯一启用的管理员。独立测试会话有效期 30 分钟。本机程序也可能取得管理权限，禁止转发端口。正式部署设置 `API_LOCAL_ADMIN_TEST=false`、`API_PUBLIC_MODE=true`，普通登录页隐藏后台入口，管理员仍在 `/admin/login` 使用账户密码登录。

## 启动与排查

在 WSL/Linux 项目根目录运行 `./start`，详细选项见 [README](../README.md)。启动器不修改账户配置，也不安装或停止数据库、Redis、追踪服务。API 启动时执行数据库迁移。访问 `/health/ready` 检查 API 和数据库；该端点不证明 Celery、投递器或设备已经就绪。任务持续排队时检查 Celery 与投递器日志，并确认各进程使用同一数据库、Redis 和 `TASK_QUEUE_NAME`。

个人值错误时先核对 `/api/me/settings` 中的 `preferences`、`effective`、`origins`。能力缺失时再核对 `sources`、`devices` 和服务端开关。旧部署使用 `migrate-personal-settings` 和 `migrate-ai-credentials` 指定目标账户迁移，先检查冲突，不向新用户复制原配置。
