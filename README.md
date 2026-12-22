# InterestRead

资讯采集、关键词筛选与 AI 调查工作台，支持 NewsNow、RSS/Feed 和本机 OpenCLI 搜索。

- **Workflow**：通过当前账户的本机 Worker 采集，按标题和来源摘要筛选，按规范化 URL 去重后入库。支持采集目标、分类配额、分页、暂停和恢复。
- **AI 调查**：围绕事件自主检索、采集和分析，生成带证据引用的报告，支持继续追问。仅资讯库模式限制外部采集。
- **个人工作台**：按账户管理资讯、来源、设备、API 密钥、通知及报告。

## 启动

需要 Linux / WSL、Python 3.12–3.13、uv、Node.js、PostgreSQL 和 Redis。

```bash
uv sync
cp .env.example .env
# 填写数据库、Redis 和凭据加密配置
./start
```

访问 <http://127.0.0.1:8000>。启动器会迁移数据库、构建前端并启动本机 Worker；平台登录状态留在设备上。创建账户：

```bash
uv run python -m src.runtime.manage create-user --username alice --migrate
```

## 项目结构

后端按业务组织：每个领域集中保存自己的 HTTP 接口、业务逻辑和专用存储代码。前端页面和测试也按业务分组。详细职责与修改入口见 [项目结构](docs/architecture.md)。

```text
src/
├── accounts/       # 账户、认证、个人设置和凭据
├── devices/        # 设备配对、授权、OpenCLI 和连接诊断
├── sources/        # 来源目录、Feed、采集、解析和字段映射
├── news/           # 资讯库、检索、URL 身份、正文缓存和入库
├── tasks/          # 任务生命周期、调度、限流和错误记录
├── workflow/       # 流式管道、关键词筛选、配额和进度
├── analysis/       # AI 调查、对话、Agent、工具和检查点
├── reports/        # 报告生成、评估、可视化和离线模板
├── notifications/  # 完成通知和邮件
├── api/            # 应用入口、路由装配、认证依赖和中间件
├── contracts/      # 共用数据协议和错误码
├── db/             # 数据库连接、共享表结构和事务工具
├── llm/            # 模型客户端和协议适配
├── runtime/        # 启动器、管理命令、服务端和本机 Worker
└── telemetry/      # 日志、Trace 和诊断投递
frontend/src/       # features/ 业务页面，shared/ 共用控件
tests/              # 按业务分组的单元和集成测试
config/             # 系统配置、配置样例和提示词
migrations/         # 数据库迁移历史
docs/               # 开发、配置和协议文档
```

## 验证

在项目根目录执行。后端集成测试需要 PostgreSQL 和 Redis，使用隔离数据库模式。

```bash
uv run python -m unittest discover -s tests -t .
npm --prefix frontend run build
npm --prefix frontend run test:errors
```

## 文档

- [项目结构与开发入口](docs/architecture.md)
- [Workflow 性能与 Agent 检索](docs/performance.md)
- [配置、采集规则和数据存储](docs/configuration.md)
- [模型设置](docs/llm.md)
- [上下文工程与继续追问](docs/context-engineering.md)
- [错误协议与诊断](docs/errors.md)
