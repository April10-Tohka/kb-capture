# kb-capture 开发环境部署指南

> 目标环境：本地开发机（WSL / Linux / macOS / Windows + Docker Desktop）。
> 范围：一键起全套容器（PostgreSQL + Kafka + AKHQ + Go 网关），Go 网关以镜像运行。
> 生产环境见 [docs/deploy-prod.md](deploy-prod.md)；架构总览见 [docs/architecture.md](architecture.md)。

## 0. 前置条件

| 依赖 | 版本要求 | 说明 |
| :--- | :--- | :--- |
| Docker | 20.10+ | `docker --version` 确认 |
| Docker Compose | v2+ | `docker compose version` 确认（`docker-compose` 旧版命令不适用） |
| Git | 任意 | 拉取代码 |
| Go（可选） | 1.25+ | 仅本地 `go run` 调试需要；纯容器部署不需要 |
| 飞书应用 | 已创建 | 在飞书开放平台创建应用，拿到 `LARK_APP_ID` / `LARK_APP_SECRET`，并已开启长连接事件订阅 |

## 1. 获取代码

```bash
git clone <你的仓库地址> kb-capture
cd kb-capture
```

## 2. 准备环境变量（dev 对称拆分）

环境变量按环境对称命名，**`TOPIC_ENV`（deploy 侧）与 `APP_ENV`（go 侧）必须一致（dev ↔ dev）**，
否则 kafka-init 创建的 topic 前缀与 Go 拼接的 topic 前缀对不上，消息发不出去。

| 文件 | 来源 | 关键字段 | 是否入库 |
| :-- | :-- | :-- | :-- |
| `deploy/.env.dev` | `deploy/.env.example` 复制 | `TOPIC_ENV=dev`、PG 密码 | 否（敏感） |
| `go/.env.dev` | `go/.env.example` 复制 | `APP_ENV=dev`、`LARK_APP_ID/SECRET`、PG 密码 | 否（敏感） |
| `python/.env.dev`（可选） | `python/.env.example` 复制 | `APP_ENV=dev` | 否（敏感） |

```bash
cp deploy/.env.example deploy/.env.dev
cp go/.env.example go/.env.dev
# 编辑两个文件，填入真实凭据：
#   go/.env.dev      → LARK_APP_ID / LARK_APP_SECRET（飞书应用）
#   deploy/.env.dev  → POSTGRES_PASSWORD（建议改为本地强密码）
#   go/.env.dev      → POSTGRES_PASSWORD 与 deploy/.env.dev 保持一致
```

> 说明：
> - `go/.env.dev` 里的 `POSTGRES_HOST=localhost` / `KAFKA_BROKER=localhost:9093` 只在本地
>   `go run` 调试时生效；容器化运行时 compose 会覆盖为服务名（`postgres` / `kafka:9092`），无需修改。
> - 生产环境的 dev/prod 切换命令见 `deploy/docker-compose.yml` 头部注释与 `docs/deploy-prod.md`。

## 3. 一键启动

```bash
# 首次构建镜像 + 启动全部容器
docker compose --env-file deploy/.env.dev -f deploy/docker-compose.yml up -d --build
```

启动时序由 compose 编排：postgres / kafka 健康检查通过后，依次执行 `migrate`（建表）、
`kafka-init`（建 topic）、`go-gateway`（启动网关）。

## 4. 验证清单

### 4.1 容器状态

```bash
docker ps
```

期望（`kb-*` 共 6 个，一次性任务除外）：

| 容器 | 期望状态 |
| :-- | :-- |
| `kb-postgres` | Up (healthy) |
| `kb-kafka` | Up (healthy) |
| `kb-akhq` | Up (healthy) |
| `kb-go-gateway` | Up |
| `kb-kafka-init` | Exited (0)（一次性任务，跑完即退） |
| `kb-migrate` | Exited (0)（一次性任务，跑完即退） |

### 4.2 网关日志

```bash
docker logs -f kb-go-gateway
```

期望输出：

```
INFO gateway started app_env=dev topic=dev.kb-lib.article.submitted.v1
INFO feishu ws listener started
INFO relay loop started interval=2s batch=100 max_retry=10
INFO rescue loop started interval=6h0m0s rescue_after=144h0m0s
[Info] connected to wss://msg-frontier-sg.larksuite.com/ws/v2?...   ← 飞书长连接成功
```

看到 `connected to wss://` 即表示飞书接入正常。若无此行，检查 `LARK_APP_ID/SECRET` 与服务器 443 出网。

### 4.3 Kafka topic

```bash
docker exec kb-kafka bash -c 'kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null' | grep kb-lib
```

期望：`dev.` 前缀共 13 个（7 业务 + 6 DLQ）：

```
dev.kb-lib.article.submitted.v1            dev.kb-lib.article.submitted.v1.dlq
dev.kb-lib.article.fetch-requested.v1      dev.kb-lib.article.fetch-requested.v1.dlq
dev.kb-lib.article.fetched.v1              dev.kb-lib.article.fetched.v1.dlq
dev.kb-lib.article.extracted.v1            dev.kb-lib.article.extracted.v1.dlq
dev.kb-lib.article.processed.v1            dev.kb-lib.article.processed.v1.dlq
dev.kb-lib.article.created.v1              dev.kb-lib.article.created.v1.dlq
dev.kb-lib.article.rejected.v1             （rejected 为终结态，无 DLQ）
```

### 4.4 端到端（推荐）

1. 往接入该网关的飞书群**发一条技术文章 URL**。
2. 检查入库（应新增一行 `status=pending`）：

   ```bash
   docker exec kb-postgres psql -U kbuser -d kb_capture -c \
     "select status, left(url,60) as url from articles order by created_at desc limit 3;"
   ```

3. 检查 outbox 投递状态（应为 `sent`）：

   ```bash
   docker exec kb-postgres psql -U kbuser -d kb_capture -c \
     "select topic, status, retry_count from outbox_events order by id desc limit 3;"
   ```

4. 可选：打开 http://localhost:8090（AKHQ），查看 `dev.kb-lib.article.submitted.v1` 是否有消息。

> 当前 Go 网关只负责「飞书消息 → 入库 + 入 Kafka」。Python 管道未上线时，文章会停留在
> `pending`，由 Go 的 rescue 循环周期重新投递保活（属正常现象，非故障）。

## 5. 本地 go run 调试（可选）

如需在 IDE / 终端直接跑 Go 网关：

```bash
# 先停容器版网关，避免与本地进程争抢飞书长连接与 outbox
docker compose --env-file deploy/.env.dev -f deploy/docker-compose.yml stop go-gateway

cd go
go run ./cmd/gateway   # 读 go/.env.dev（config.Load 按 APP_ENV 加载 .env.{env}）
```

本地进程经 `localhost:9093`（Kafka EXTERNAL listener）连入容器内 Kafka，经 `localhost:5432` 连 PG。

## 6. 停止 / 清理

```bash
# 停止并移除容器（保留数据卷）
docker compose --env-file deploy/.env.dev -f deploy/docker-compose.yml down

# 连同数据卷一起清空（谨慎：PG 数据、Kafka 数据、topic 全部删除）
docker compose --env-file deploy/.env.dev -f deploy/docker-compose.yml down -v
```

重启后 topic 由 `kafka-init` 自动重建，表结构由 `migrate` 自动重放（幂等）。

## 7. 常见问题

| 现象 | 排查 |
| :-- | :-- |
| 网关日志 `topic=dev.kb-lib.article.*.v1` 但 Kafka 里没有 / 消息发不出去 | `TOPIC_ENV`（deploy/.env.dev）与 `APP_ENV`（go/.env.dev）不一致；改为一致后重建 topic 或重启 kafka-init |
| `ERROR connect postgres` | PG 容器未 healthy（等几秒）；`POSTGRES_PASSWORD` 在 deploy 与 go 两侧不一致 |
| `ERROR new kafka producer` | Kafka 未 healthy；检查 `docker logs kb-kafka` |
| 无 `connected to wss://` | `LARK_APP_ID/SECRET` 错误；本机 443 出网被墙（飞书新加坡接入点） |
| 修改了 `contracts/kafka/kafka_topics.md` | 同步改 `go/internal/kafkaio/topics.go`、`python/kb_pipeline/kafkaio/topics.py`、`deploy/kafka/init-topics.sh`（契约唯一真相源，禁止代码自建 topic） |
| 修改了 `contracts/database/database_schema.md` | 同步在 `deploy/migrations/` 加迁移，重启 `migrate` 服务应用 |
