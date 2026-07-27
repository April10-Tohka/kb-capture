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
│   ├── migrations/         # gateway schema (0001_init.sql)
│   └── Dockerfile
├── contracts/        # Go/Python 共享的 Kafka 契约(唯一真相源)
│   └── kafka_topics.md
├── rag_pipeline/     # Python RAG 离线管道: Fetcher/Extractor/Embedder + DLQ
│   ├── core/               # fetch / extract / chunk / metadata / embedding / qdrant_store
│   ├── services/           # fetcher / extractor / embedder (各消费循环 + 状态机)
│   ├── dlq/                # retry_consumer(指数退避重投)
│   ├── db/                 # schema.sql(rag schema) / models / repository
│   ├── kafka_io/           # topics / producer / consumer_base
│   └── tests/              # 纯逻辑单测
├── python/           # 旧实现(仅保留 rag/online 在线问答 + api/worker/common/venv)
├── deploy/           # docker-compose / migrations / kafka 初始化 / .env
│   ├── docker-compose.yml  # postgres + kafka(KRaft) + qdrant + akhq + migrate
│   ├── migrations/         # golang-migrate 格式(0001-0008 旧表 + 0009 gateway schema + 0010 rag schema)
│   └── kafka/init-topics.sh
├── docs/             # 设计文档与方案
└── scripts/          # 启动/维护脚本
```

## 快速开始

```bash
# 1) 起基础设施(从仓库根)
docker compose --env-file deploy/.env -f deploy/docker-compose.yml up -d
#    migrate 容器会自动应用 deploy/migrations/*.up.sql(含 0009 gateway schema + 0010 rag schema)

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

## 配置项（环境变量）

| 变量 | 说明 | 默认值 |
| --- | --- | --- |
| `PG_DSN` | PostgreSQL 连接串 | 必填 |
| `KAFKA_BOOTSTRAP` | Kafka broker | `localhost:9092` |
| `FEISHU_APP_ID` / `FEISHU_APP_SECRET` | 飞书应用凭证（兼容 `LARK_*`） | — |
| `DEDUP_COOLDOWN_SECONDS` | 去重冷却窗口 | `86400` |
| `RELAY_POLL_INTERVAL_MS` | relay 轮询间隔 | `500` |
| `RELAY_BATCH_SIZE` | relay 每批投递条数 | `100` |
| `RELAY_MAX_RETRY` | 单条最大重试次数（超过仅告警不丢弃） | `10` |
| `HTTP_ADDR` | 健康检查监听地址 | `:8081` |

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
