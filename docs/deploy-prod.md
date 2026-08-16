# kb-capture 生产环境部署指南

> 目标环境：**单台云服务器（Linux x86_64 / arm64）**，全部组件容器化运行在 Docker Compose 内。
> 与开发环境（[docs/deploy-dev.md](deploy-dev.md)）唯一差异：环境变量用 `.env.prod` 侧、`TOPIC_ENV/APP_ENV=prod`。
> 架构总览见 [docs/architecture.md](architecture.md)。

## 0. 网络与架构要点（先读）

- **全部容器跑在同一台服务器、同一 compose 网络**，容器间用服务名互访：
  `postgres:5432` / `kafka:9092`（不依赖 EXTERNAL listener，无需修改 `KAFKA_ADVERTISED_HOST`）。
- **飞书接入是 WebSocket 长连接出站**：由网关主动连飞书开放平台（新加坡接入点），
  **不需要公网入站端口 / 回调 URL / 域名**。
- **必须保证服务器 443 出网可达飞书**，否则网关连不上。
- 对外需要开放的只有可选的运维端口（AKHQ 等），见 §6 安全注意事项。

## 1. 服务器准备

1. 购买/准备一台云服务器（1C2G 起；`x86_64` 或 `arm64` 均可，镜像已按平台构建）。
2. 安装 Docker Engine + Compose 插件（官方文档：https://docs.docker.com/engine/install/）：
   ```bash
   # Ubuntu/Debian 示例
   sudo apt-get update
   sudo apt-get install -y ca-certificates curl
   curl -fsSL https://get.docker.com | sudo sh
   docker --version && docker compose version
   ```
3. 将当前用户加入 `docker` 组，避免每条命令都要 sudo（重新登录生效）：
   ```bash
   sudo usermod -aG docker $USER
   ```
4. 防火墙建议：默认**只开 SSH（22）**；如需远程看 AKHQ 再临时开 8090（用完即关），见 §6。

## 2. 获取代码与敏感文件

`.env.dev` / `.env.prod` 等敏感文件**不进 git**（被 `.gitignore` 忽略），模板（`*.env.example`）入库。
服务器上需要从模板复制填写。

```bash
git clone <你的仓库地址> kb-capture
cd kb-capture

# 生产环境变量（从模板复制后填写，见 §3）
cp deploy/.env.prod.example deploy/.env.prod
cp go/.env.prod.example go/.env.prod
chmod 600 deploy/.env.prod go/.env.prod
```

## 3. 配置生产参数

### 3.1 `deploy/.env.prod`（compose / kafka-init 用）

| 字段 | 值 | 说明 |
| :-- | :-- | :-- |
| `POSTGRES_PASSWORD` | **改成强随机密码** | 同时要同步到 `go/.env.prod` 的同一字段 |
| `TOPIC_ENV` | `prod` | ⚠️ 必须与 `go/.env.prod` 的 `APP_ENV` 一致 |
| `KAFKA_ADVERTISED_HOST` | `localhost`（默认） | 全部容器化时无需改；仅当有容器外客户端要连 EXTERNAL listener（9093）时才改为服务器内网/公网 IP |

### 3.2 `go/.env.prod`（Go 网关凭据）

| 字段 | 值 | 说明 |
| :-- | :-- | :-- |
| `LARK_APP_ID` / `LARK_APP_SECRET` | 飞书生产应用凭据 | 建议与开发用应用区分 |
| `POSTGRES_PASSWORD` | 同 `deploy/.env.prod` | 保持一致 |
| `APP_ENV` | `prod` | ⚠️ 与 `deploy/.env.prod` 的 `TOPIC_ENV` 一致 |
| `RESCUE_ENABLED` / `RESCUE_INTERVAL` / `RESCUE_AFTER` | 保持默认 | rescue 补偿循环，保活 pending 消息（默认 6h 扫、144h 重投，须小于 Kafka 保留期 7 天） |

> `POSTGRES_HOST` / `KAFKA_BROKER` 会被 compose 覆盖为服务名，`.env.prod` 里的值仅非容器调试时生效。

### 3.3 单 broker 默认即可

当前 Kafka 为单节点（partitions=1, replication-factor=1）。个人项目单 broker 无需调整。
若未来扩容多 broker，需同步：`deploy/kafka/init-topics.sh` 调大 partitions/replication-factor、
compose 的 kafka 服务配置 KAFKA_* 参数（依据 `contracts/kafka/kafka_topics.md` 通用配置）。

## 4. 构建 + 启动

```bash
# 关键：GO_ENV_FILE 指向 go/.env.prod；--env-file 指向 deploy/.env.prod
GO_ENV_FILE=../go/.env.prod docker compose --env-file deploy/.env.prod -f deploy/docker-compose.yml up -d --build
```

启动时序：postgres / kafka 健康检查 → `migrate`（建表）→ `kafka-init`（建 `prod.` 前缀 topic）→ `go-gateway`。

> `GO_ENV_FILE` 是 compose 插值变量，控制 `go-gateway.env_file` 用哪份 go 环境文件
> （默认 `../go/.env.dev`，生产必须显式指定 `../go/.env.prod`）。

## 5. 验证清单

### 5.1 容器状态

```bash
docker ps
```

期望与开发环境相同（`kb-postgres`/`kb-kafka`/`kb-akhq`/`kb-go-gateway` Up，`kb-kafka-init`/`kb-migrate` Exited(0)）。

### 5.2 网关日志（注意是 `prod` 前缀）

```bash
docker logs -f kb-go-gateway
```

```
INFO gateway started app_env=prod topic=prod.kb-lib.article.submitted.v1
INFO feishu ws listener started
[Info] connected to wss://msg-frontier-sg.larksuite.com/ws/v2?...
```

### 5.3 Kafka topic 为 `prod.` 前缀（共 13 个）

```bash
docker exec kb-kafka bash -c 'kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null' | grep kb-lib
```

### 5.4 端到端

往飞书群发一条 URL，确认：

```bash
docker exec kb-postgres psql -U kbuser -d kb_capture -c \
  "select status, left(url,60) as url from articles order by created_at desc limit 3;"
docker exec kb-postgres psql -U kbuser -d kb_capture -c \
  "select topic, status, retry_count from outbox_events order by id desc limit 3;"
```

- `articles` 新增 `status=pending` 行；`outbox_events` 新增 `topic=prod.kb-lib.article.submitted.v1`、`status=sent` 行。
- 此时 Python 管道未上线，文章停留 `pending` 属正常（rescue 保活）；上线 Python 后自动流转。

## 6. 安全注意事项

| 项 | 建议 |
| :-- | :-- |
| 数据库/Kafka 端口 | **不要对公网开放**：5432 / 9092 / 9093 只监听内网（云安全组只开 22）。容器已映射到 0.0.0.0，靠云防火墙兜底 |
| AKHQ（8090） | 生产建议**关闭**：`docker compose ... stop akhq`；如需使用，仅临时对可信 IP 开放，用完即停 |
| 敏感文件 | `deploy/.env.prod` / `go/.env.prod` 保持 `chmod 600`，不要 `git add`、不要贴进工单/聊天 |
| 凭据轮换 | 飞书应用密钥泄漏时，在开放平台重置并同步更新 `go/.env.prod` |
| 备份 | PG 数据在 `pgdata` 卷。定期备份：`docker exec kb-postgres pg_dump -U kbuser kb_capture > backup_$(date +%F).sql`；恢复用 `psql` |
| 服务器时区 | 容器时区由镜像内置 tzdata，默认 UTC；如需本地时区，在 compose 的 go-gateway 加 `TZ=Asia/Shanghai` 环境变量 |

## 7. 日常运维

```bash
# 查看/跟踪日志
docker logs -f kb-go-gateway
docker logs -f kb-kafka

# 重启单个服务（改配置后）
docker compose --env-file deploy/.env.prod -f deploy/docker-compose.yml restart go-gateway

# 升级（拉新代码 → 重新构建 → 重建有变更的服务）
git pull
GO_ENV_FILE=../go/.env.prod docker compose --env-file deploy/.env.prod -f deploy/docker-compose.yml up -d --build

# 停止
GO_ENV_FILE=../go/.env.prod docker compose --env-file deploy/.env.prod -f deploy/docker-compose.yml down
```

## 8. 常见问题

| 现象 | 排查 |
| :-- | :-- |
| 网关日志无 `connected to wss://` | 服务器 443 出网被禁/被墙；`LARK_APP_ID/SECRET` 错误；飞书应用未启用长连接 |
| `ERROR connect postgres` / `new kafka producer` | 对应容器未 healthy；两侧 `POSTGRES_PASSWORD` 不一致 |
| 消息发不出去 / topic 前缀不对 | `TOPIC_ENV`（deploy）与 `APP_ENV`（go）不一致；`GO_ENV_FILE` 未指向 `go/.env.prod`（误用了 dev 环境文件） |
| 文章一直 pending | 正常（Python 管道未上线，rescue 保活）。排查可用 `docker exec kb-postgres psql -U kbuser -d kb_capture -c "select * from article_processing_logs order by created_at desc limit 5;"` |
| 迁移/表结构变更 | 改 `contracts/database/database_schema.md` → `deploy/migrations/` 加迁移 → 重建 `migrate` 服务应用 |
