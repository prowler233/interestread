# InterestRead

资讯采集、关键词筛选与 AI 调查工作台，支持 NewsNow、RSS/Feed 和本机 OpenCLI 搜索。

- **Workflow**：通过当前账户的本机 Worker 采集，按标题和来源摘要筛选，按规范化 URL 去重后入库。支持采集目标、分类配额、分页、暂停和恢复。
- **AI 调查**：围绕事件自主检索、采集和分析，生成带证据引用的报告，支持继续追问。仅资讯库模式限制外部采集。
- **个人工作台**：按账户管理资讯、来源、设备、API 密钥、通知及报告。

## 启动

安装 Docker Desktop（启用 WSL 集成）或 Docker Engine + Compose。在项目根目录运行：

```bash
docker compose up -d --build
```

Docker Desktop 中的项目名称为 **interestread**。构建完成后，点击该项目的启动按钮即可启动整套服务，无需再运行 `start`。访问 <http://127.0.0.1:8000>；追踪页面为 <http://127.0.0.1:16686>。

Compose 包含 MySQL 8.4、Redis、API（含前端页面）、Celery Worker、任务投递器、本机采集 Worker、OpenCLI 浏览器桥、Collector 和 Jaeger。数据库就绪后 API 自动迁移，后台组件等待 API 健康检查通过后启动。所有服务配置自动重启。

首次运行会在持久卷中生成数据库密码和个人凭据加密主密钥；已有 `.env` 中的加密主密钥会沿用。模型、采集与提示词继续在 `config/` 管理，SMTP 等选项可参照 `.env.example` 放入 `.env`。数据库和 Redis 地址由容器内部连接设置提供。

```bash
# 查看状态、日志、停止；停止不会删除数据卷
docker compose ps
docker compose logs -f api worker local-worker
docker compose stop
# 修改代码后重新构建并更新
docker compose up -d --build
# 创建账户，交互输入密码
docker compose exec api python -m src.runtime.manage create-user --username alice
```

需要使用本机浏览器登录态时，保留已安装的 OpenCLI 浏览器扩展。首次配对地址见 `docker compose logs local-worker`；在已登录的工作台确认一次，之后设备身份由持久卷保留。浏览器桥仅发布在本机 `127.0.0.1:19825`，不能与另一套宿主机 OpenCLI daemon 同时占用该端口。普通 RSS、榜单和正文读取也由采集容器执行。

已有宿主机安装切换前，先备份并迁入数据库、Redis、设备身份和 `.state` 数据；不要直接连接一个空库替换现有安装。历史追踪卷默认保留 `interestread-tracing_badger` 的物理名称，Docker 项目名称已经统一为 `interestread`。

如果 WSL 的 Docker 凭据助手报 `exec format error`，可使用不含认证数据的项目专用客户端配置；如果镜像加速地址返回 403，可在构建时指定官方仓库地址，不必更改全局 Docker 设置：

```bash
mkdir -p .state/docker-client
printf '{}\n' > .state/docker-client/config.json
DOCKER_CONFIG="$PWD/.state/docker-client" docker compose build \
  --build-arg NODE_IMAGE=registry-1.docker.io/library/node:24-bookworm-slim \
  --build-arg PYTHON_IMAGE=registry-1.docker.io/library/python:3.12-slim-bookworm
# 镜像已构建的本机后续直接 docker compose up -d 即可
```

## 项目结构

后端按业务组织：每个领域集中保存自己的 HTTP 接口、业务逻辑和专用存储代码。前端页面和测试也按业务分组。详细职责与修改入口见 [项目结构](docs/architecture.md)。

```text
src/
├── accounts/       # 账户、认证、个人设置和凭据
├── devices/        # 设备配对、授权、本机采集 Worker、OpenCLI 和连接诊断
├── sources/        # 来源目录、Feed、采集、解析和字段映射
├── news/           # 资讯库、检索、URL 身份、正文缓存和入库
├── tasks/          # 任务生命周期、Celery 执行与投递、调度、限流和错误记录
├── workflow/       # 流式管道、关键词筛选、配额和进度
├── analysis/       # AI 调查、对话、Agent、工具和检查点
├── reports/        # 报告生成、评估、可视化和离线模板
├── notifications/  # 完成通知和邮件
├── api/            # 应用入口、路由装配、认证依赖和中间件
├── contracts/      # 共用数据协议和错误码
├── db/             # 数据库连接、共享表结构和事务工具
├── llm/            # 模型客户端和协议适配
├── runtime/        # 容器引导与管理命令
└── telemetry/      # 日志、Trace 和诊断投递
frontend/src/       # features/ 业务页面，shared/ 共用控件
tests/              # 按业务分组的单元和集成测试
config/             # YAML/JSON 配置、样例和提示词；不放 Python 代码
migrations/         # 数据库迁移历史
docs/               # 开发、配置和协议文档
```

## 验证

在 Linux/WSL 项目根目录执行。后端集成测试使用 MySQL 8.4 和 Redis，并为每个测试创建隔离数据库。通过 `DATABASE_URL` 提供具有创建测试数据库权限的专用测试账户；应用运行账户无需这些权限。构建应用镜像时会检查并构建前端。

```bash
docker compose run --rm -T -e DATABASE_URL -e INTERESTREAD_CONTAINER_DATABASE=false -v "$PWD/tests:/app/tests:ro" api python -m unittest tests.db.test_mysql
docker compose build api
npm --prefix frontend run test:errors
```

## 文档

- [项目结构与开发入口](docs/architecture.md)
- [MySQL 配置与已有数据迁移](docs/mysql.md)
- [Workflow 性能与 Agent 检索](docs/performance.md)
- [配置、采集规则和数据存储](docs/configuration.md)
- [模型设置](docs/llm.md)
- [搜索服务与 Tavily 配置](docs/search.md)
- [上下文工程与继续追问](docs/context-engineering.md)
- [错误协议与诊断](docs/errors.md)
