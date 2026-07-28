# kb-capture — 飞书群驱动的个人知识库

飞书群消息驱动的素材抓取与 RAG 知识库：飞书群丢链接 → Go 网关归一化/去重/入队 → Kafka → Python RAG 离线管道抓取/分块/向量化 → Qdrant 向量库 → @机器人检索问答。

> 架构与契约以 `docs/` 下设计文档为准：
> - `docs/feishu_rag_gateway_design.md` — Go 网关（飞书接入 + outbox/relay）完整方案
> - `docs/rag_offline_pipeline_qdrant.md` — Python RAG 离线管道（Fetcher/Extractor/Embedder）
> - `contracts/kafka_topics.md` — Go ↔ Python 的 Kafka 消息契约（唯一真相源）

## 核心原则

**Go 与 Python 除 Kafka 外没有任何直接耦合**——不共享数据库表、不共享代码包。即便二者用同一个 PostgreSQL 实例，也用不同 schema（`gateway` / `rag`）隔离。

## 环境与运行

- **代码位置**：WSL Debian（`\\wsl$\Debian\home\tohka\kb-capture\`，WSL 内 `/home/tohka/kb-capture`）
- 宿主机：Windows 10
- 运行时：WSL Debian 内原生 docker engine（非 Docker Desktop）
- 网络：应用经端口映射走 `localhost` 访问容器（PG `5432` / Kafka EXTERNAL `9093` / Qdrant `6333`）

## 技术栈

- **Go 网关（`feishu-gateway/`）**：飞书 WS 长连接收群消息 → URL 提取/归一化 → 带冷却窗口去重 + Transactional Outbox（同事务原子）→ relay 后台循环投递 `rag.url.ingest` 到 Kafka。依赖 `lark-oapi-sdk-go/v3`、`pgx/v5`、`kafka-go`。
- **Python RAG 管道（`rag_pipeline/`）**：消费 `rag.url.ingest` → 抓取/提取/分块/Gemini Embedding → Qdrant + PostgreSQL（`rag` schema）。3 个 Kafka 消费服务（Fetcher/Extractor/Embedder）+ DLQ 重试，同步实现。依赖 `kafka-python`、`psycopg`、`httpx`/`playwright`、`trafilatura`、`langchain`/`langchain-google-genai`、`qdrant-client`。
- **基础设施（`deploy/`）**：PostgreSQL + Kafka（KRaft，官方 apache/kafka 镜像）+ Qdrant + AKHQ，统一 `docker-compose.yml` 编排。

## 目录

```
kb-capture/
├── feishu-gateway/   # Go 网关: 飞书接入 + outbox/relay (cmd/gateway)
│   ├── cmd/gateway/        # 单二进制入口, ws-listener + relay 两 goroutine
│   ├── internal/           # config / feishu / urlx / dedup / outbox / relay / kafkaio
│   └── Dockerfile
├── rag_pipeline/     # Python RAG 离线管道: Fetcher/Extractor/Embedder + DLQ
│   ├── core/               # fetch / extract / chunk / metadata / embedding / qdrant_store
│   ├── services/           # fetcher / extractor / embedder (各消费循环 + 状态机)
│   ├── dlq/                # retry_consumer(指数退避重投)
│   ├── db/                 # models / repository
│   ├── kafka_io/           # topics / producer / consumer_base
│   └── tests/              # 纯逻辑单测
├── contracts/        # Go/Python 共享的 Kafka 契约(唯一真相源)
│   └── kafka_topics.md
├── deploy/           # docker-compose / migrations / kafka 初始化 / .env
│   ├── docker-compose.yml  # postgres + kafka(KRaft) + qdrant + akhq + migrate
│   ├── migrations/         # golang-migrate: 0001_init.{up,down}.sql (gateway+rag schema)
│   └── kafka/init-topics.sh
├── schema/           # 数据库结构快照
│   └── snapshot.sql         # pg_dump --schema-only 导出(由 update_snapshot.sh 生成)
├── docs/             # 设计文档与方案
└── scripts/          # start_infra / start_go / start_python / update_snapshot / db_clean_legacy
```

## 快速开始

```bash
# 1) 起基础设施(从仓库根)
docker compose --env-file deploy/.env -f deploy/docker-compose.yml up -d
#    migrate 容器自动应用 deploy/migrations/0001_init.up.sql(建 gateway+rag schema)
#    kafka-init 自动创建 rag.* 等 topic

# 2) 配置网关环境变量
cp feishu-gateway/.env.example feishu-gateway/.env  # 填入 FEISHU_APP_ID/SECRET 等

# 3) 运行 Go 网关
cd feishu-gateway && go run ./cmd/gateway
#    飞书群丢一条含链接的消息 → gateway.outbox_events 落库 → relay 投递 rag.url.ingest

# 4) 运行 Python RAG 离线管道(另开终端)
cd rag_pipeline && python -m venv venv && source venv/bin/activate
pip install -r requirements.txt && playwright install chromium
cp .env.example .env  # 填入 GEMINI_API_KEY 等
cd .. && bash scripts/start_python.sh
#    Fetcher/Extractor/Embedder/DLQ 四进程消费 rag.* → Qdrant tech_blog_kb 入库
```

## 环境变量（三份独立 .env，各服务各自加载）

项目有三个 `.env` 文件，**互不加载对方的文件**，各管各的：

| 文件 | 谁加载 | 加载方式 | 内容 |
| --- | --- | --- | --- |
| `deploy/.env` | docker-compose（容器） | `docker compose --env-file deploy/.env` | 仅 compose 容器变量：`POSTGRES_USER/PASSWORD/DB`、`KAFKA_ADVERTISED_HOST` |
| `feishu-gateway/.env` | Go 网关 | `start_go.sh` 进 `feishu-gateway/` 后 `source .env` + `godotenv.Load()` | `PG_DSN`、`KAFKA_BOOTSTRAP`、`FEISHU_APP_ID/SECRET`、`DEDUP_*`、`RELAY_*`、`HTTP_ADDR` |
| `rag_pipeline/.env` | Python 管道 | `start_python.sh` 进 `rag_pipeline/` 后 `load_dotenv()` | `PG_DSN`、`KAFKA_BOOTSTRAP`、`GEMINI_API_KEY`、`EMBEDDING_*`、`QDRANT_*`、`RAW_DIR`、`DLQ/FETCH_*` |

各文件复制对应 `.env.example` 为 `.env` 后填值（`.env` 已被 `.gitignore` 忽略）。`PG_DSN`/`KAFKA_BOOTSTRAP` 在两个应用 `.env` 里重复出现是正常的——两个服务是独立进程，各自连同一个 PG/Kafka。

## 数据库结构

完整表结构快照见 **`schema/snapshot.sql`**（schema-only，不含数据），可直接查看当前项目有哪些表/字段/索引。迁移源在 `deploy/migrations/0001_init.{up,down}.sql`（migrate 服务自动应用）。

当前在用的两个 schema（旧 `public` 表已废弃删除）：

- **`gateway` schema**（Go 网关）：`url_seen`（冷却去重）、`outbox_events`（outbox/relay）
- **`rag` schema**（Python 管道）：`url_state`（URL 状态机）、`chunk_registry`（Qdrant point_id 注册）、`processing_failures`（失败日志）

**改了迁移后重新生成快照**（在 WSL 内，需 docker）：
```bash
bash scripts/update_snapshot.sh   # 强制重跑 migrate → pg_dump gateway+rag schema → 覆盖 schema/snapshot.sql
```

**旧库清理**（已跑到旧 0010 的库想切到新 0001_init，二选一）：
```bash
# 方式 A: 清空卷重起(最干净, 会丢数据)
docker compose --env-file deploy/.env -f deploy/docker-compose.yml down -v
docker compose --env-file deploy/.env -f deploy/docker-compose.yml up -d

# 方式 B: 不丢卷, 跑一次性清理 SQL 删旧表+重置 migrate 版本, 再 up
docker compose --env-file deploy/.env -f deploy/docker-compose.yml exec -T postgres \
  psql -U kbuser -d kb_capture < scripts/db_clean_legacy.sql
docker compose --env-file deploy/.env -f deploy/docker-compose.yml up -d --force-recreate migrate
```

## 测试

```bash
cd feishu-gateway
go test ./...                       # 默认: urlx 单测 + 集成测试自动 skip
# 集成测试(对着 deploy/ 的 compose):
PG_DSN="postgres://kbuser:kbpass@localhost:5432/kb_capture?sslmode=disable" \
KAFKA_BOOTSTRAP=localhost:9093 \
go test -run 'TestEnqueueURL|TestRelay' -v ./...
```

## 已知限制

- 短链接不在 Go 侧展开，留给 Python Fetcher 跟随 HTTP 3xx 自然覆盖。
- 飞书消息第一期只处理 `text`，卡片/图片消息暂不解析其中链接。
- relay 单实例运行（`FOR UPDATE SKIP LOCKED` 已为多实例预留，但未强制要求多实例测试）。
