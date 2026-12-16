# InterestRead 配置归属与持久化

核对日期为 2026-12-15，数据库迁移版本为 `20261216_25`。本文件记录配置项、存储位置和修改入口，不保存任何真实值。个人操作不会回写共享 YAML 或 .env。

## 个人设置

| 内容 | 持久化位置 | 如何修改 |
| --- | --- | --- |
| 默认模式、包含及排除关键词、通知邮箱 | PostgreSQL `user_preferences.preferences` 中的 `default_task_type`、`keyword`、`notification_email` | 个人设置 |
| NewsNow、Feed、OpenCLI 的 Workflow 勾选 | 同一行的 `source_ids`，三类共用一个 ID 列表 | 信息源 → 保存选择 |
| 自定义 Feed 名称、公开地址、验证时间 | `user_feeds`，按 `user_id` 隔离 | 信息源 → Feed，先拉取并解析，验证成功才保存。删除会移除对应勾选 |
| 个人设备、持久客户端身份、令牌摘要、上报能力、已授权能力、登录状态枚举、检查时间、最近连接时间 | `user_devices`，按用户和设备隔离；一次性配对请求在 `device_pairings` | 信息源 → OpenCLI。本机客户端自动发起配对，使用已登录网页会话一次性确认，同一 client_id 重连复用设备主键并安全合并同名历史重复设备 |
| 个人分析 Key、联网搜索 Key | `user_credentials`，按用户、用途和服务商分别加密 | API 密钥。两个用途独立，不互相借用，不回退服务器 Key |
| 账户、密码哈希、已验证的恢复邮箱 | `users` | 账户安全。恢复邮箱和通知邮箱用途不同 |
| 账户角色、停用状态、个别账户的并发与每日额度 | `users`，由管理员维护 | 管理权限由服务器终端管理，后台可调整状态和额度。未覆盖的额度采用系统值 |

`GET /api/me/settings` 返回本人配置、默认值、生效值、来源和设备目录及安全的系统摘要；来源统一返回在线/离线、登录状态与可用性，不再分区展示。`PUT /api/me/preferences` 整体替换个人偏好，调用方应保留仍需使用的其他字段。Feed 另有 `/api/me/feeds`；设备配对使用 `/api/device/pair/start|approve|claim`，设备领取与回传使用 `/api/device/exchange`，设备令牌只保存摘要。用户归属来自认证会话。

新账户使用 Agent 模式、空关键词、空通知邮箱。创建时若知乎热榜可用，将其 ID 写入该账户的初始选择。保留老账户已有值。以后主动清空或重置来源不会自动选回知乎。个人 Workflow 必须有至少一个可用来源。

## 全局设置

| 位置 | 管理内容 |
| --- | --- |
| 服务端环境或根目录 `.env` | PostgreSQL、Redis、系统 API 密钥、个人凭据加密主密钥、SMTP 发件服务、注册总开关、认证与会话、默认额度和限流、队列与投递策略、追踪开关和端点、混合向量模型路径/权重/默认阈值、用户正文缓存 TTL 与本机读取超时/回退。字段见 [.env.example](../.env.example) |
| `config/crawl.yaml` | NewsNow 接口、公共热榜和默认 Feed 目录、全局及分组开关、并发、超时、重试、响应大小限制。静态 OpenCLI 命令和网页读取白名单只供系统范围使用。示例见 [crawl.example.yaml](../config/crawl.example.yaml) |
| `config/filter.yaml` | 生成平台查询时的词数和字符上限，不存个人关键词 |
| `config/llm.yaml` | 允许的模型、服务商、协议、端点、联网搜索能力。缺省时读取 `llm.example.yaml` |
| `config/agent.yaml`、`config/prompts/` | 默认分析模型、运行与上下文预算、工具限制、重试、阶段提示词 |
| `config/registration.json` | 管理员暂停或恢复注册的部署级状态，仍受 `API_REGISTRATION_ENABLED` 总开关限制 |
| `config/report_policy.json` | 报告评估标准和展示限制 |
| `compose.tracing.yaml`、`config/tracing/` | 可选的追踪基础设施 |

采集、筛选限制与 Agent 设置中可由环境覆盖的字段，按进程环境、`.env`、对应 YAML、代码默认值的顺序取值。修改服务端文件后重启相关进程。真实配置文件和密钥不纳入 Git。更换主密钥之前须安排旧凭据迁移，否则已有密文可能无法读取。

## 选择、授权与运行数据

- **Workflow** 按本次请求、个人偏好、应用中性值的顺序解析模式、来源和关键词。NewsNow 拉取热榜，Feed 拉取订阅内容，OpenCLI 运行已授权的榜单或搜索。选择搜索能力时需要包含关键词。
- **Agent** 使用当前账户可访问的已启用来源，不继承 Workflow 勾选和关键词。添加个人 Feed 后，即便未勾选 Workflow，Agent 也可以使用它。设备发现、设备授权和 Workflow 勾选是三个不同操作。联网搜索是 Agent 的独立能力。
- **设备本地** 保存 OpenCLI 安装、浏览器配置和平台登录状态。`./start` 在当前 WSL/Linux 环境中自动检测并读取本机 OpenCLI 目录；本机客户端首次运行生成并持久化稳定 client_id，自动打开带一次性密钥的已登录网页配对页，确认后由本地客户端领取设备凭证并原子保存到 `~/.config/interestread/device.json`（目录 0700、文件 0600，可用 `INTERESTREAD_DEVICE_FILE` 覆盖），服务器只保存令牌摘要。后续启动自动认证同步；平台登录态始终留在设备上。`./start --no-opencli` 可以跳过检测。不同电脑部署时请在实际安装 OpenCLI 的电脑上运行 `uv run python -m src.local_worker https://你的服务域名`。
- **单次任务** 可选服务端允许的分析服务商及模型。任务使用 `processing_runs.config_snapshot` 冻结本次设置与协议，后续修改个人偏好不会重写旧快照。可识别的个人 Feed 地址属于来源快照的一部分，只能提交公开、无密钥地址。已撤销的设备权限不能靠旧快照恢复。
- **运行记录** 包括设备请求及结果 `device_jobs`、会话 `user_sessions`、验证码摘要 `account_codes`、审计 `admin_actions`、任务投递和分析检查点。Redis 用于队列、限速和临时缓存。它们不承担个人偏好的持久化。
- **范围限制** 当前支持手动发起 Workflow。订阅周期调度和通知邮件自动投递仍未实现。通知邮箱已能保存，账户找回邮件使用独立的恢复邮箱。平台能力是否可用还取决于本机登录状态、参数和输出格式。

## 资讯保留、设备与本机测试

- 服务端环境变量或 `.env` 控制全局保留策略。按最后采集时间满 `NEWS_ARCHIVE_DAYS=30` 天归档，满 `NEWS_EXPIRE_DAYS=90` 天过期。过期天数必须大于归档天数。重新采集会更新最后采集时间。
- `NEWS_CLEANUP_ENABLED=true` 时，投递进程启动后及每小时按批清理过期正文、摘要和摘录。清理无法直接撤销。保留标题、链接、来源、时间与观察记录。事件种子、事件关联资讯和报告引用保留正文，存在排队或运行任务的账户暂缓清理。设为 `false` 仅关闭内容清理。
- 设备每 90 秒同步登录状态，执行前复查。信息源页在来源卡片中统一展示可用与不可用项；未登录、离线、检查失败或状态未知时直接置灰，无需登录且可用的来源正常显示。经网页会话配对的设备自动授权其发现的能力，临时离线保留已保存选择和授权，恢复连接后自动生效。缺少登录适配器时只开放明确不依赖浏览器的只读命令，仍可能受平台访问限制。服务器只接收状态枚举，登录失效不会自动撤权。
- 仅在可信单机测试时设置 `API_LOCAL_ADMIN_TEST=true`，用 `./start` 启动后访问 `/admin`，自动登录唯一启用的管理员。独立测试会话有效期 30 分钟。本机程序也可能取得管理权限，禁止转发端口。正式部署设置 `API_LOCAL_ADMIN_TEST=false`、`API_PUBLIC_MODE=true`，普通登录页隐藏后台入口，管理员仍在 `/admin/login` 使用账户密码登录。

## 启动与排查

在 WSL/Linux 项目根目录运行 `./start`，详细选项见 [README](../README.md)。启动器不修改账户配置，也不安装或停止数据库、Redis、追踪服务。API 启动时执行数据库迁移。访问 `/health/ready` 检查 API 和数据库；该端点不证明 Celery、投递器或设备已经就绪。任务持续排队时检查 Celery 与投递器日志，并确认各进程使用同一数据库、Redis 和 `TASK_QUEUE_NAME`。

个人值错误时先核对 `/api/me/settings` 中的 `preferences`、`effective`、`origins`。能力缺失时再核对 `sources`、`devices` 和服务端开关。旧部署使用 `migrate-personal-settings` 和 `migrate-ai-credentials` 指定目标账户迁移，先检查冲突，不向新用户复制原配置。
