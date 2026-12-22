# 项目结构与开发入口

以业务作为目录边界。同一业务的路由、规则、执行流程和专用存储放在一起；共用的运行设施单独保留。

## 后端业务

| 目录 | 职责 | 常用入口 |
| --- | --- | --- |
| `src/accounts/` | 注册、登录、管理员、恢复邮箱、个人偏好与加密凭据 | `api.py`、`auth.py`、`preferences.py`、`credentials.py` |
| `src/devices/` | 设备配对、能力授权、任务领取回传、OpenCLI 连接 | `api.py`、`service.py`、`opencli.py`、`diagnostics.py` |
| `src/sources/` | 来源目录、个人 Feed、来源采集、响应解析和字段映射 | `api.py`、`catalog.py`、`collect.py`、`parse.py`、`mapping.py` |
| `src/news/` | 资讯库、检索、URL 去重、正文缓存及批量入库 | `api.py`、`library.py`、`identity.py`、`persistence.py`、`batch_writer.py` |
| `src/tasks/` | 任务创建、状态、暂停恢复、投递、限流和错误 | `api.py`、`runs.py`、`dispatch.py`、`failures.py` |
| `src/workflow/` | 非 AI 采集管道、关键词规则、分页与配额、阶段检查点 | `pipeline.py`、`filter.py`、`keywords.py`、`scheduling.py`、`stage.py` |
| `src/analysis/` | 调查执行、继续追问、筛选、统计与持久上下文 | `api.py`、`service.py`、`conversation.py`、`store.py`、`checkpoint.py` |
| `src/reports/` | HTML 报告、质量评估、个人复核、可视化 | `api.py`、`render.py`、`evaluation.py`、`templates/` |
| `src/notifications/` | 任务完成通知与邮件发送 | `service.py`、`mail.py` |

`analysis/agent/` 保存 Agent 循环、阶段协议、计划、上下文压缩及工具注册机制；`analysis/tools/` 保存接入资讯、来源、网页和统计业务的工具。

来源适配只负责把外部响应转换为 `news/models.py` 的 `NewsItem`。URL 规范化和资讯身份统一在 `news/identity.py`，其他业务直接引用模型与身份模块。关键词筛选归 Workflow，AI 的证据筛选归调查业务。

## 基础设施

- `src/api/app.py` 创建 FastAPI 应用，`src/api/__init__.py` 装配各业务路由；中间件、认证依赖和 HTTP 错误转换在同一目录。
- `src/contracts/` 保存跨业务的传输模型、错误码和公开错误协议。
- `src/db/` 保存数据库连接、共享表结构及通用事务、分页工具。业务专用存储实现随业务放置。
- `src/llm/` 保存模型客户端、请求响应模型和服务商适配器。
- `src/telemetry/` 保存结构化日志、Trace、脱敏及诊断投递。
- `src/runtime/` 仅保存容器引导与账户管理命令。任务执行与投递入口为 `src/tasks/worker.py`，独立设备采集入口为 `src/devices/local_worker.py`。

统一启动使用 `docker compose up -d`，入口为根目录 `compose.yaml`，Docker 项目名为 `interestread`。API、任务执行与投递、浏览器采集、数据库、Redis 和追踪服务均由 Compose 管理。管理命令通过 `docker compose exec api python -m src.runtime.manage` 执行。

旧宿主机启动器 `start` / `src.runtime.start` 已移除，进程启动、健康检查与重启统一由 Compose 管理。独立设备仍可通过 `python -m src.devices.local_worker <服务地址>` 配对。迁移历史、个人配置与持久卷继续保留，支持已有数据升级。

## 前端与测试

`frontend/src/features/` 按业务组织：`account/` 账户与通用设置，`admin/` 管理，`library/` 资讯库，`tasks/` 工作台，`analysis/` 调查，`workflow/` 采集设置、规则编辑、进度和错误流程图。`sources/` 的来源选择组件仅在 Workflow 采集设置中使用。

`frontend/src/shared/` 放多业务使用的控件，包括弹窗、分页、错误卡片与 Trace 详情；共享 HTTP 客户端与会话状态位于 `frontend/src/api.ts`。

`tests/` 下的业务目录与后端对应，跨业务测试显式引用 `tests.<业务>.test_*` 中的测试夹具。在根目录运行 `python -m unittest discover -s tests -t .`；单独运行一类测试，例如 `python -m unittest discover -s tests/devices -t .`。

## 修改约定

1. 先确定行为所属业务，再在该目录修改路由、服务或存储；业务代码直接引用实际定义模块。
2. HTTP 路由负责参数、认证和响应转换，具体规则放在业务实现中。新增路由在 `src/api/__init__.py` 注册。
3. 新增来源在 `sources/` 维护解析和映射；新增 Agent 能力在 `analysis/tools/` 注册，并调用所属业务服务。
4. 修改数据库结构时新增迁移。历史迁移承担已有部署的升级路径，需要保留。
5. `.env`、个人配置、`.state/` 和 `output/` 属于运行数据；依赖环境与前端构建产物由各自工具管理。缓存目录和编译产物由 `.gitignore` 排除。

## 配置代码与部署配置

配置模型随业务维护，根目录 `config/` 只存部署数据、样例和提示词，不再作为 Python 包导入。

| 配置代码 | 管理内容 |
| --- | --- |
| `src/api/settings.py` | HTTP 访问控制、注册与会话 |
| `src/accounts/credential_settings.py` | 个人凭据加密主密钥 |
| `src/sources/settings.py` | 来源与采集参数，读取 `config/crawl.yaml` |
| `src/workflow/settings.py` | 关键词与筛选参数，读取 `config/filter.yaml` |
| `src/analysis/settings.py` | 调查预算、上下文和提示词，读取 `config/agent.yaml` |
| `src/llm/settings.py` | 模型目录与协议，读取 `config/llm.yaml` |
| `src/tasks/settings.py` | 队列、重试、投递与限流 |
| `src/tasks/snapshots.py` | 创建与恢复任务配置快照 |
| `src/news/settings.py` | 资讯保留策略 |
| `src/db/settings.py` | 数据库连接 |
| `src/notifications/settings.py` | SMTP；无需数据库或 Redis 配置 |

失效的本机管理员测试开关、正文采集回退开关和固定队列高低水位已清理。Workflow 的目标动态水位仍由采集业务管理；投递器只负责速率限制。当前配置与任务恢复均拒绝已淘汰的参数；含旧配置的任务需按当前配置新建。账户迁移命令负责迁移旧个人数据，不在启动时自动复制。

目录约定参考 [FastAPI Best Practices](https://github.com/zhanymkanov/fastapi-best-practices) 的按领域组织方式，以及 [FastAPI 全栈模板](https://github.com/fastapi/full-stack-fastapi-template) 对应用代码和部署资源的划分。采用每个业务集中路由、规则、存储和配置的布局，避免新增通用 `services/`、`utils/` 目录把业务重新打散。

无执行逻辑的来源检测配置、公开正文缓存参数和 OpenCLI 参数覆盖已移除。SMTP 通道固定使用 SSL，不再提供无效的 SSL 开关。任务恢复不再丢弃或转换废弃字段；旧参数会明确报错。
