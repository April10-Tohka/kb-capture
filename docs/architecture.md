# kb-capture 系统架构总览

> 本文档描述「个人技术图书馆」的整体架构。**契约文档是唯一真相源**：
> - Kafka Topic 定义：`contracts/kafka/kafka_topics.md`
> - 数据库 Schema 定义：`contracts/database/database_schema.md`
> - 本文档只做总览与模块布局说明，出现冲突时以契约为准。

## 1. 目标与范围

用户在飞书群转发技术文章 URL，系统自动完成：抓取网页 → 保存快照 → 提取正文 →
判断有效性 → 提取元数据 → AI 整理结构化知识笔记 → 保存清洗后原文 →
形成一个长期保存的 Article Asset，供用户像浏览个人技术图书馆一样阅读和分类管理。

## 2. 组件划分

| 组件 | 语言 | 职责 |
| :--- | :--- | :--- |
| Go 网关 | Go | 飞书接入；从事件提取 URL；URL 归一化；冷却去重(`url_seen`)；Transactional Outbox 保证消息不丢失；relay 后台投递；rescue 补偿循环重新投递过期消息 |
| Python 管道 | Python | 5 个独立 stage，通过 Kafka 解耦：URL Dispatcher / Fetch Worker / Extractor / AI Worker / Asset Writer |
| PostgreSQL | - | 唯一权威源：文章状态、处理日志、知识资产、标签、分类 |
| Kafka | - | Go 与 Python 之间、Python 各 stage 之间的消息总线 |

> 未纳入 MVP（后续阶段）：飞书完成通知（Go 消费 `created`/`rejected` 回执）、
> 检索索引（`created` 的另一消费方，可按需用 PG 全文检索）。

## 3. 端到端数据流

```
用户 → 飞书群
  │
  ▼
[Go 网关] 提取 URL → 归一化 → 冷却去重(url_seen)
  │  同一本地事务: 创建 articles 行(status=pending) + 写入 outbox_events
  ▼
[Relay 后台循环] 轮询 outbox_events → 投递 Kafka
  │
  ▼  dev.kb-lib.article.submitted.v1
[Python URL Dispatcher]  → dev.kb-lib.article.fetch-requested.v1
  ▼
[Python Fetch Worker] 抓取 + 落盘快照(snapshot_path)
  ├→ 有效: dev.kb-lib.article.fetched.v1
  └→ 无效: dev.kb-lib.article.rejected.v1 (articles.status=invalid, 终结)
  ▼
[Python Extractor] 正文提取 + Markdown 化 + 元数据(title/author/published_at)
  ├→ 有效: dev.kb-lib.article.extracted.v1
  └→ 无效: dev.kb-lib.article.rejected.v1 (终结)
  ▼
[Python AI Worker] LLM 结构化输出(summary/category/tags/core_points/note)
  ▼  dev.kb-lib.article.processed.v1 (自包含资产写入命令)
[Python Asset Writer] 落盘 article.md / metadata.json / snapshot + 写 article_assets 等表
  ▼  dev.kb-lib.article.created.v1
(通知 / 检索索引, 后续阶段)
```

## 4. 阶段与 Topic 映射

见 `contracts/kafka/kafka_topics.md` §4 与 `contracts/database/database_schema.md` §0。
`articles.status` 状态机：`pending → fetching → extracted → processing → completed`，
终结态：`invalid`（无效文章）、`failed`（重试耗尽，进 DLQ）。

## 5. 可靠性设计

- **消息不丢失**：Go 侧用 Transactional Outbox——「判重 + 建 articles 行 + 写 outbox_events」
  在同一本地事务内完成，relay 后台循环投递，发送失败不丢弃、保持 pending 下一轮重试。
- **阶段解耦**：Python 各 stage 通过 Kafka topic 解耦，任一阶段故障只影响该 stage，
  消息保留在 topic 内等待恢复（7 天 retention）。
- **DLQ**：每个消费点对应 `.dlq` topic；重试耗尽的消息进 DLQ，由告警/人工介入。
  `rejected` 是正常终结态判定，不走 DLQ。
- **幂等**：`articles.uk_url` 防止重复资产；`article_assets.uk_article_id` 一对一；
  stage 消费侧以 `article_id` 为 key，同一文章消息有序。
- **消息补偿（rescue）**：Outbox 只保证「消息最终投递到 Kafka」，不保证被消费。
  Kafka 保留期（默认 7 天）会物理删除无人消费的消息，导致 `articles` 卡在 `pending`
  而消息已消失的数据不一致。Go 网关的 `internal/rescue` 后台循环（与 relay 平行）做补偿：
  周期性扫描 `status='pending'` 且「最近一次投递已超过 `RESCUE_AFTER`（默认 6 天，< 保留期）」
  的文章（此时消息将死/已死），从 `outbox_events` 读取原始 submitted payload 重新入队，
  复用 relay 重新投递，使消息始终保持新鲜（**保活优先**）。存在未投递 outbox 行或近期已投递
  行时跳过，避免重复堆积。Python 消费者需对同一 `article_id` 幂等处理（dispatcher 仅做
  pending→fetching 状态流转），重复 submitted 无副作用。配置：
  `RESCUE_ENABLED`（默认 true）/ `RESCUE_INTERVAL`（默认 6h）/ `RESCUE_AFTER`（默认 144h）。

## 6. 存储布局

```
data/library/{article_id}/
├── article.md          # AI 整理后的知识笔记（含清洗后原文全文）
├── metadata.json       # 稳定结构化的文章元数据
└── snapshot/
    ├── raw.html        # 收藏时刻的网页证据/备份
    └── meta.json       # 抓取过程信息
```

- `snapshot_path` / `article_path` 记录在 `articles` 表。
- Python 侧通过 `kb_pipeline/storage` 抽象落盘，后续可替换为 S3。

## 7. 目录结构

```
go/                          # 飞书网关 (Go)
├── cmd/gateway/main.go      # 入口: 飞书事件监听 + relay 启动
└── internal/
    ├── config/              # 环境变量配置
    ├── feishu/              # 飞书接入 (client / handler)
    ├── urlx/                # URL 提取与归一化
    ├── dedup/               # url_seen 冷却去重
    ├── outbox/              # outbox_events 读写 + 事务编排
    ├── relay/               # outbox 后台投递循环
    ├── rescue/              # 补偿循环: 重新投递 pending 且消息将死的文章
    └── kafkaio/             # producer + topics.go(topic 常量, 唯一真相源)

python/                      # 抓取-提取-AI-资产管道 (Python)
├── pyproject.toml
└── kb_pipeline/
    ├── config.py            # 环境变量配置
    ├── kafkaio/             # topics.py(topic 常量) / consumer / producer
    ├── db/                  # articles 状态流转 + assets 读写
    ├── storage/             # 快照/资产落盘抽象
    ├── llm/                 # LLM 抽象(provider 可配)
    └── stages/              # dispatcher / fetch_worker / extractor / ai_worker / asset_writer
                             # 每个 stage 独立可运行: python -m kb_pipeline.stages.<stage>
```

## 8. 本地开发

1. 一键启动全套（基础设施 + Go 网关容器）：
   `docker compose --env-file deploy/.env.dev -f deploy/docker-compose.yml up -d --build`
   （PostgreSQL / Kafka / AKHQ / Go 网关；topic 由 `kafka-init` 自动创建，迁移由 `migrate` 服务应用）。
2. 停服：`docker compose --env-file deploy/.env.dev -f deploy/docker-compose.yml down`（加 `-v` 清数据卷）。
3. 单跑 Go 网关调试（不走容器）：`cd go && go run ./cmd/gateway`
   （`config.Load` 按 `APP_ENV` 读 `go/.env.dev`；连接地址为 localhost，走 Kafka EXTERNAL listener）。
4. 新增/变更 Topic：先改 `contracts/kafka/kafka_topics.md`，再同步
   `go/internal/kafkaio/topics.go`、`python/kb_pipeline/kafkaio/topics.py`、`deploy/kafka/init-topics.sh`。
5. 新增/变更表：先改 `contracts/database/database_schema.md`，再在 `deploy/migrations/` 添加迁移。

## 9. 部署

> 详细步骤（可照做验证）见两份部署文档：
> - 开发环境：[docs/deploy-dev.md](deploy-dev.md)
> - 生产环境：[docs/deploy-prod.md](deploy-prod.md)

### 9.1 环境变量组织（dev / prod 对称拆分）

所有环境变量文件按环境对称命名，**`TOPIC_ENV`（deploy 侧）与 `APP_ENV`（应用侧）必须一致**，
否则 kafka-init 创建的 topic 前缀与 Go/Python 拼接的 topic 前缀对不上：

| 环境 | docker-compose（kafka-init 用）        | Go 网关（compose env_file 注入） | 前缀 |
| :--- | :------------------------------------- | :------------------------------- | :--- |
| dev  | `deploy/.env.dev`（`TOPIC_ENV=dev`）   | `go/.env.dev`（`APP_ENV=dev`）   | `dev` |
| prod | `deploy/.env.prod`（`TOPIC_ENV=prod`） | `go/.env.prod`（`APP_ENV=prod`） | `prod` |

- `.env.dev` / `.env.prod` 含凭据，被 `.gitignore` 忽略、不入库；模板为 `*.env.example` / `*.env.prod.example`。
- compose 中 `go-gateway.env_file` 用插值 `${GO_ENV_FILE:-../go/.env.dev}`：dev 零配置默认命中，
  prod 部署时用 `GO_ENV_FILE=../go/.env.prod` 切换。
- 容器内 Go 的 `POSTGRES_HOST`/`KAFKA_BROKER` 被 compose `environment` 显式覆盖为服务名
  （`postgres` / `kafka:9092`），不依赖 EXTERNAL listener。

### 9.2 本地（开发机）

```bash
# 启动（首次构建镜像）
docker compose --env-file deploy/.env.dev -f deploy/docker-compose.yml up -d --build
# 查看网关日志
docker logs -f kb-go-gateway
# 停止
docker compose --env-file deploy/.env.dev -f deploy/docker-compose.yml down
```

### 9.3 生产（单台云服务器 + docker compose，推荐同构方案）

1. 服务器装 Docker + Compose；拉取代码（`go/.env.prod` 等敏感文件不进 git，需在服务器上
   由 `go/.env.prod.example` / `deploy/.env.prod.example` 复制填写）。
2. 按需调整生产参数：
   - `deploy/.env.prod`：`KAFKA_ADVERTISED_HOST`（仅当有容器外客户端连 EXTERNAL listener 时改
     内网/公网 IP；全部容器化则保持服务名互访即可）、强密码；
   - 若多 broker，按 `contracts/kafka/kafka_topics.md` 通用配置调大
     `deploy/kafka/init-topics.sh` 的 partitions / replication-factor 并同步 kafka 服务 KAFKA_* 参数。
3. 启动：
   ```bash
   GO_ENV_FILE=../go/.env.prod docker compose --env-file deploy/.env.prod -f deploy/docker-compose.yml up -d --build
   ```
4. 网络说明：飞书接入为 **WebSocket 长连接出站**，无需公网入站端口/回调 URL；只需保证服务器
   443 出网可达飞书开放平台。容器间互访走 compose 内部网络（postgres:5432 / kafka:9092）。
5. 后续 Python 管道容器化时，以 `context: ../python` 加入同套 compose，各 stage 独立服务，
   env_file 同样按 `${PY_ENV_FILE:-../python/.env.dev}` 注入，连接地址覆盖为服务名。
