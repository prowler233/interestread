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

## Workflow 三阶段流水线与恢复

Workflow 在 `src/workflow/pipeline.py` 内保持采集、筛选和写入并发。Celery 只负责投递整个任务；Redis Streams 负责任务内候选消息。采集、分页和候选由 `src/sources/collect.py` 与 `src/workflow/redis_streams.py` 协作持久化，筛选结果由 Lua 原子落状态，MySQL 事务提交后才确认 Stream ②。

```mermaid
flowchart LR
    subgraph Durable[Redis 持久状态 · 同一 run hash slot]
        P[页面 Hash 与关键词轮询状态]
        H[候选 Hash\n签名、完整 NewsItem、状态、筛选结果、Stream ID]
        S1[(Stream ① · pending_filter)]
        Q[配额 Hash\n文章身份、任务数、小标题数]
        S2[(Stream ② · pending_store)]
    end
    C[采集协程] -->|先保存原始页面| P
    P -->|逐项投递 · Lua①| H
    H --> S1
    S1 -->|XREADGROUP / XAUTOCLAIM| F[筛选协程]
    F -->|算法在 Lua 外运行| F
    F -->|Lua③ · 配额 / 状态 / ACK| Q
    F --> H
    F --> S2
    S2 -->|XREADGROUP / XAUTOCLAIM| W[写入协程]
    W --> B[内存 Buffer\n最多 100 条或 1 秒]
    B -->|MySQL 事务 + Upsert| DB[(MySQL 业务结果)]
    DB -->|提交成功后 Lua④| H
    DB -->|提交成功后 ACK| S2
    C -->|Lua② · 页号 CAS / 轮询游标 / 耗尽| P
    F -. kept/excluded 反馈配额 .-> C
    H -. 实际待筛选与待入库数 / 高低水位 .-> C
```

Redis key 使用 `interestread:workflow:{<run-id>}:` 前缀，花括号内 run ID 是 Cluster hash tag。`:candidates` 保存候选签名到完整候选记录；`:pending_filter` 与 `:pending_store` 是两个 Stream；`:quotas` 保存文章身份到小标题集合及累计配额；`:pages` 保存未完成页面原文；`:polling` 保存各来源、小标题、关键词的分页轮次、轮询游标和耗尽状态；`:urls` 保存规范化 URL 去重索引；`:meta` 保存 execution_version、总量及待处理水位。未完成 key 不设 TTL。Compose 中 Redis 开启 AOF `everysec`、持久卷和 `noeviction`。

候选状态只有 `pending_filter → pending_store → stored` 或 `pending_filter → excluded`。Lua① 在一个 Redis 脚本中校验版本、写候选 Hash、写 Stream ① 并更新采集统计；同签名再次投递返回 `already_exists`。Lua② 先存页面，再在所有页面签名都能从候选 Hash 找到时按预期页号 CAS 推进，并同时持久化关键词轮询游标与耗尽状态。Lua③ 只负责筛选后的原子分类/任务配额、结果状态、Stream ② 投递和 Stream ① ACK；筛选算法仍在 Python 运行。Lua④ 仅在 MySQL 事务提交后标记 `stored` 并 ACK Stream ②。

MySQL 的文章身份仍由归属和规范化 URL 确定。`collection_observations` 按 run 与位置 Upsert；`collection_source_observations` 按 run、文章和来源唯一 Upsert；`collection_category_relations` 按 run、文章和小标题唯一插入。新增 kept 观察唯一索引，避免同一任务重复关系。写入在事务内合并文章、来源观察和分类，重复投递不会重复增加关系或重新计入成功数。

恢复入口仍是任务重投后的 `run_pipeline → _run_streaming_workflow`。入口先通过 MySQL 任务租约获取新 execution_version，再从 MySQL 恢复实际提交的来源与分类关系，从 Redis 恢复候选、页面、配额和轮询状态；接着核对 Consumer Group、Pending、未读 Stream 项与候选状态。Hash 中仍为 pending 的候选若对应消息缺失，会用带版本及预期 Stream ID 的补偿 Lua 重新投递；已提交的候选会核对任务观察、来源观察和分类关系后补记 `stored`。如果 Redis 元数据整体丢失，会记录 critical 告警，以 MySQL 已提交关系重新播种配额并从来源继续采集，不能凭空完成任务。

主动暂停时 Workflow 先显示 `pausing`，更新 execution_version 并围栏 Redis；旧 Worker 的后续数据库提交及 Redis 消息操作都会失效。Worker 清理流水线后把任务置为 `paused`；若 Worker 被强制终止，租约巡检在租约过期后完成暂停。已停泊等待设备的 Workflow 可直接置为 `paused`，设备 job claim 绑定旧版本，继续时从阶段检查点重建逻辑请求。浏览器关闭或 SSE 断开不停止后台任务。设备等待由 Workflow 阶段检查点与设备 job 唤醒；Worker 或服务器故障由 Celery late ACK/Worker Lost 重投及 MySQL outbox 租约巡检统一重调度。

高水位暂停采集、低水位恢复采集的背压计数来自 Hash 中 `pending_filter` 与 `pending_store` 状态，因此被 Consumer Group 领取但尚未 ACK 的消息仍计入在途量。小标题和任务总量配额在 Lua③ 中反馈给采集调度；关键词只保留轮询游标、页号和耗尽标记，不再设收录上限。完成前先等待采集协程、筛选协程和 Buffer 写入结束，再由 Lua barrier 确认候选 Hash 没有 pending 状态、两个 Group 没有 Pending 或未读消息并关闭新投递；最后由 MySQL execution_version guard 原子提交最终报告与终态。报告基于 MySQL 已提交记录。

Redis AOF 使用每秒 fsync，进程或整机故障仍可能丢失最近约一秒的 Redis 写入；候选消息、页缓存与 Stream 没有跨 Redis/MySQL 分布式事务。MySQL Upsert、候选 Hash 补偿和执行版本围栏覆盖跨系统提交/ACK 窗口；它们不构成跨系统原子提交。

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
