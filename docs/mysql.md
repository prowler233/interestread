# MySQL 数据库

当前运行数据库为 MySQL 8.4，Compose 服务名为 `mysql`，数据目录挂载到独立的 `mysql` 持久卷。Redis、采集、任务、账户和报告的业务接口保持不变。

连接配置使用 `DATABASE_URL`，格式为 `mysql://用户名:密码@主机:3306/数据库`。同步管理命令使用 PyMySQL，异步应用使用 aiomysql；由数据库适配层选择驱动。容器连接地址与密码由引导器读取持久化的 `mysql.password` 自动设置。个人凭据加密主密钥继续使用原来的 `credentials.key`，不能重新生成或覆盖。

MySQL 使用独立的 Alembic 基线 `migrations/mysql_versions/`。初始 DDL 已冻结，不随应用模型的后续修改而变化。

## 数据库差异适配

`src/db/mysql.py` 集中处理 UTC 时间、UUID、JSON 查询、冲突写入、DML 返回结果和事务期间的互斥锁。数据库不提供 `LISTEN/NOTIFY`，任务投递继续以 SQL 发件箱为准，并使用已有 Redis 连接发送唤醒提示，定时巡检继续兜底；任务终态通知也由业务事务写入 `run_notification_outbox`。
