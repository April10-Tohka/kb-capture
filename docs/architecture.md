# 项目架构文档 (kb-capture)

> 适用版本：Phase 0–9 全部落地后的当前状态（2026-07-17）。
> 本文是「读懂整个项目」的入口，不假设读者看过任何历史对话。

---

## 0. 一句话定位

一个**飞书群驱动的个人知识库抓取 Agent**：

飞书群丢链接 → 自动抓取正文 → Gemini 生成结构化 Markdown 笔记 → **主存 PostgreSQL（权威源）** + 派生输出（飞书知识库 Wiki + 本地 Obsidian）→ 对入库内容做向量化（Qdrant）支持 RAG → 在飞书群用 `/ask` 提问，机器人回带引用的答案。

设计铁律：**PostgreSQL 是唯一权威源**；飞书 Wiki / Obsidian / Qdrant 都是「派生副本」，PG 里的 notes 丢了才是真丢，派生输出失败只记 `sync_*=failed` 不影响笔记本身。

---

## 1. 技术栈总览

| 层 | 技术 | 说明 |
|---|---|---|
| 基础设施语言 | **Go** | 飞书 WS 接入、URL 校验去重、Outbox、Kafka 中继/补偿/重试调度 |
| AI / 数据语言 | **Python 3.13** | 抓取、Gemini 笔记生成、PG 落库、飞书 Wiki 写入、Obsidian 写入、向量化、RAG 检索 |
| 消息队列 | **Apache Kafka 4.3.1** (KRaft，免 Zookeeper) | 解耦「抓取指令」与「处理」，提供重试/DLQ 基础 |
| 数据库 | **PostgreSQL 16** | system of record，存 notes / tasks / chunks / processed_commands / outbox |
| 向量库 | **Qdrant 1.18** | 笔记分块向量存储，RAG 检索 |
| AI | **Google Gemini** | 笔记结构化生成、embedding（gemini-embedding-001）、RAG 答案合成 |
| 飞书 | 飞书开放平台（**国际版** `larksuite.com`） | 群消息事件 + 发消息回群 |
| 检索服务 | **FastAPI + Uvicorn** | `/retrieve` `/ask` `/health` |
| 编排 | **docker-compose** + 三个终端启动脚本 | infra / go / python 分开跑 |

---

## 2. 整体数据流（架构图）

```
                        飞书群消息
                            │
                            ▼
                   ┌──────────────────┐
                   │  Go go-service   │  (飞书 WS 长连接收事件)
                   │  - 校验/去重      │
                   │  - Outbox 双写 PG │
                   └──────────────────┘
                      │           │
       普通链接(含URL) │           │ 命令(/ask 等)
                      ▼           ▼
         relay: outbox→Kafka   commandProducer→Kafka
              article.tasks          feishu.commands
                      │           │
                      ▼           ▼
        ┌──────────────────┐  ┌──────────────────────┐
        │ Python consumer  │  │ Python feishu_router │
        │ (搬运工/Porter)   │  │ (命令路由)            │
        │ article.tasks →   │  │ 解析→retrieve(Qdrant)│
        │ article.tasks.proc│  │ +ask(Gemini)         │
        └─────────┬────────┘  └──────────┬───────────┘
                  │                      │ send_text 回飞书群
                  ▼
        ┌──────────────────────────────┐
        │ Python worker_process(Worker) │  线程池并发(默认4)
        │ A抓取→B生成→C落库→D飞书→E Obs │
        │ →F向量化Qdrant                │
        │ 失败→article.tasks.retry(退避)│
        └──────────┬───────────────────┘
                   │ 到期重试
        ┌──────────────────────────────┐
        │ Python worker_retry(延迟层)   │
        │ retry_at 未到→循环回 retry    │
        │ 到期→发回 process 重试        │
        └──────────────────────────────┘
                  │ 落库 notes (PG 权威源)
                  ▼
        ┌──────────────────┐
        │  PostgreSQL 16   │  notes / tasks / chunks / processed_commands / outbox
        └──────────────────┘
                  ▲
        compensate: notes.sync_*=failed → 重发 article.sync → 重新派生

  补偿/调度(Go 侧后台循环):
    relay      = 扫 outbox(pending) → 投递 Kafka → 标 sent
    scheduler   = 扫 tasks(retry_scheduled 到期) → 写新 outbox → 翻 pending
    compensate  = 扫 notes(sync_failed) → 发 article.sync → 翻 failed→pending
```

**两条独立链路、五个独立进程（Python 侧）**：
- `article.tasks` 三级链路：Go relay → **Porter (`consumer.py`)** 极速转发到 `article.tasks.process` → **Worker (`worker_process.py`)** 线程池并发处理 → **Retry (`worker_retry.py`)** 延迟重试层。
- `feishu.commands` 链路：Go commandProducer → **Python `feishu_router.py`**（命令问答）。
- **Python `api/server.py`**：FastAPI 检索服务（被 `feishu_router` 内部 import 调用，也可单独 HTTP 访问）。

> 为什么拆三级？原来的单线程 `consumer.py` 既消费又处理，一旦某条消息的外部调用（Gemini/飞书/Qdrant）卡住，后面所有新链接都被阻塞。三级拆分后：Porter 只转发（毫秒级、几乎不崩），处理慢/重试都在 `worker_process` 的线程池里消化，且每条消息都有**请求超时 + 墙钟超时**兜底，不会拖垮整条流（详见 §8.1 / K1 已解决）。

---

## 3. 功能清单

| 编号 | 功能 | 负责方 | 阶段 |
|---|---|---|---|
| F1 | 飞书群链接捕获（WS 收消息、抽取 URL、去重） | Go `ingest` + `feishu` | Phase 4 |
| F2 | 文章抓取与正文抽取（微信直取 `#js_content`，readability 回落，拦截检测） | Python `a_fetch` | Phase 5 |
| F3 | AI 结构化笔记生成（Gemini；薄页面走轻量笔记分支） | Python `b_generate` | Phase 5/6 |
| F4 | 多端持久化：PG（权威）+ 飞书 Wiki + Obsidian | Python `c_persist`/`d_push_feishu`/`e_write_obsidian` | Phase 5/6 |
| F5 | 向量化与 RAG（Qdrant 切片 + embedding，retrieve/ask） | Python `f_rag` + `rag/` | Phase 7 |
| F6 | 飞书命令路由（`/ask` `/search` `/notes` `/help`，中文「问：」） | Python `feishu_router` | Phase 8 |
| F7 | 检索 HTTP API（`/retrieve` `/ask` `/health`） | Python `api/server` | Phase 8 |
| F8 | 可靠性：三级处理链路(搬运工/Worker/延迟层) + 各 stage 请求超时 + 墙钟超时 + 幂等 + 重试 + DLQ | Python `consumer`/`worker_process`/`worker_retry`/`feishu_router` + 迁移 `0005` | Phase 9 / 9.5 |
| F9 | 运维可视化与工具：AKHQ（Kafka UI）、注入/演练/检视脚本 | `tools/`、`akhq` | Phase 7/9 |

---

## 4. docker-compose 各服务职责

文件：`deploy/docker-compose.yml`（从仓库根目录执行，无需 `cd deploy`）。

| 服务 | 镜像 | 端口 | 角色 | 生命周期 |
|---|---|---|---|---|
| **postgres** | `postgres:16` | 5432 | **唯一权威数据源**，存全部业务表 | 常驻 |
| **kafka** | `apache/kafka:4.3.1` | 9092(容器内)/9093(宿主) | 消息中间件，KRaft 单节点，双 listener（INTERNAL `kafka:9092` 供容器间；EXTERNAL `localhost:9093` 供 WSL 宿主进程） | 常驻 |
| **kafka-init** | `apache/kafka:4.3.1` | — | **一次性**：执行 `deploy/kafka/init-topics.sh` 创建 6 个 topic（见 §7） | 跑完即退出 (`restart: "no"`) |
| **qdrant** | `qdrant/qdrant:v1.18` | 6333/6334 | 向量库 | 常驻 |
| **migrate** | `migrate/migrate:latest` | — | **一次性**：`golang-migrate` 应用 `deploy/migrations/*.sql`（0001~0005），**建表的唯一规范入口** | 跑完即退出 |
| **akhq** | `tchiotludo/akhq` | 8090→8080 | Kafka Web 治理面板，看 topic / 消费组 lag / 消息内容 | 常驻 (`unless-stopped`) |

> **Kafka 端口说明**：容器 `9092` 仅 docker 网络内组件（kafka-init、akhq）用；Go / Python 是 WSL 宿主进程，走映射出来的 `localhost:9093`。`KAFKA_ADVERTISED_HOST` 设 `localhost`（原 `host.docker.internal` 在原生 WSL 内解析不到）。

### ⚠️ 关于「谁负责建表」的澄清（你之前困惑的点）

- **规范做法**：`migrate` 服务在 `postgres` 健康后自动跑 `golang-migrate up`，依次应用 `deploy/migrations/0001_init.up.sql` … `0005_processed_commands.up.sql`，**所有表（含 `processed_commands`）都在这建**，且带版本追踪（`schema_migrations` 表）。
- **Python 里的 `ensure_processed_commands()`**：这是我在 Phase 9 调试时**额外加的防御性自愈合**——它对 `processed_commands` 执行 `CREATE TABLE IF NOT EXISTS`。它**只在表真的不存在时才建**，表存在时是空操作（no-op）。
- **你看到的日志 `✓ processed_commands 表已就绪（缺失则自动创建）` 是每次启动都会打印的**，它只是汇报「ensure 跑过了」，而**不代表 migrate 失败了**。也就是说：正常情况 migrate 已经建好表，Python 那行只是冗余确认，无害。
- 之所以加它：早期一次演练里 `migrate` 当时没把 0005 落库（时机/版本问题），导致 router 首条消息 SQL 报错、整个进程静默崩溃。加自愈合是为了「哪怕迁移漏了也不崩」。属于防御性冗余，不是把 migrate 的活抢走。

如果你希望代码「职责干净」，可以把 Python 这处自愈合删掉（让建表完全归 migrate）；保留也完全没问题。这不影响功能。

---

## 5. 目录结构

```
kb-capture/
├── go/                          # Go 基础设施服务 go-service
│   ├── cmd/go-service/main.go   # 入口：PG/Kafka/飞书WS/三个后台循环
│   └── internal/
│       ├── ingest/              # 校验 + url_hash 去重 + Outbox 双写
│       ├── relay/               # outbox(pending) → Kafka
│       ├── scheduler/           # tasks(retry_scheduled) → 重投
│       ├── compensate/          # notes(sync_failed) → article.sync 补偿
│       ├── feishu/              # 飞书 WS 客户端 + 命令解析 + 转发
│       ├── kafka/               # producer / topics 常量
│       └── repo/                # sqlc 生成的 PG 访问层
├── python/                      # Python AI worker + 检索服务
│   ├── common/                  # config / db / 各 repo / feishu_client / kafka_producer
│   ├── worker/
│   │   ├── process.py           # 文章摄取流水线 A→B→C→D→E→F 入口
│   │   ├── consumer.py          # 【搬运工 Porter】消费 article.tasks → 极速转发 article.tasks.process
│   │   ├── worker_process.py    # 【处理端 Worker】线程池并发消费 article.tasks.process（重试/DLQ）
│   │   ├── worker_retry.py      # 【延迟层】消费 article.tasks.retry，retry_at 到期发回 process
│   │   ├── feishu_router.py     # 消费 feishu.commands（命令路由+幂等+重试/DLQ）
│   │   └── stages/              # a_fetch / b_generate / c_persist / d_push_feishu / e_write_obsidian / f_rag
│   ├── rag/                     # embed.py / retrieve.py（Qdrant 检索 + Gemini 合成）
│   ├── api/server.py            # FastAPI 检索服务
│   ├── tools/                   # inject.py / drill_phase9.py / inspect_qdrant.py / rag_cli.py
│   └── requirements.txt
├── deploy/
│   ├── docker-compose.yml
│   ├── .env / .env.example
│   ├── kafka/init-topics.sh
│   └── migrations/              # 0001~0005 SQL
├── scripts/
│   ├── start_infra.sh           # 终端1：docker compose up
│   ├── start_go.sh              # 终端2：go run
│   └── start_python.sh          # 终端3：api + router + consumer（带日志前缀+落盘）
└── docs/
    ├── architecture.md          # 本文
    └── phase9_drill.md          # Phase 9 可靠性演练清单
```

---

## 6. 配置：`deploy/.env` 关键项

| 变量 | 默认 | 用途 |
|---|---|---|
| `POSTGRES_*` | localhost:5432 / kbuser / kbpass / kb_capture | PG 连接 |
| `KAFKA_BROKER` | `localhost:9093` | Python 走 EXTERNAL listener |
| `KAFKA_ADVERTISED_HOST` | `localhost` | Kafka 对外 advertised 地址 |
| `GEMINI_API_KEY` / `GEMINI_MODEL` | — / `gemini-2.5-flash` | Gemini 生成与 embedding 共用 key |
| `EMBEDDING_MODEL` / `EMBEDDING_DIM` | `gemini-embedding-001` / `1536` | embedding 模型与维度 |
| `OBSIDIAN_DIR` | `/mnt/c/Users/Minato/Desktop/计算机知识库` | WSL 下挂载的宿主机 Obsidian 目录 |
| `LARK_APP_ID` / `LARK_APP_SECRET` | — | 飞书应用凭证 |
| `LARK_WIKI_SPACE_ID` / `LARK_WIKI_PARENT_NODE_TOKEN` | — / 空(根) | 飞书知识库空间与父节点 |
| `QDRANT_HOST` / `QDRANT_PORT` | localhost / 6333 | 向量库 |
| `RAG_API_PORT` | 8000 | FastAPI 端口 |

> Go 侧另有自己的配置读取（`internal/config`），关键项同名或对应（PG 连接串、Kafka brokers、飞书 appid/secret、各个后台循环间隔）。

---

## 7. Kafka Topics

| Topic | 生产者 | 消费者 | 用途 |
|---|---|---|---|
| `article.tasks` | Go `relay` | **Porter `consumer.py`** | 文章摄取指令入口（key=url_hash），Porter 只转发不处理 |
| `article.tasks.process` | Porter `consumer.py` / Retry `worker_retry.py` | **Worker `worker_process.py`** | 真正干活的 topic（并发处理流水线） |
| `article.tasks.retry` | **Worker `worker_process.py`** | **Retry `worker_retry.py`** | 延迟重试缓冲：payload 带 `retry_at`，到期后由 retry 层发回 `process` |
| `article.tasks.dlq` | Worker `worker_process.py` | （人工/治理） | 文章处理超限/毒消息死信 |
| `article.sync` | Go `compensate` | （预留） | 派生输出补偿事件 |
| `feishu.commands` | Go `commandProducer` | Python `feishu_router.py` | 飞书命令（key=message_id） |
| `feishu.commands.dlq` | Python `feishu_router.py` | （人工/治理） | 命令处理失败死信 |

由 `deploy/kafka/init-topics.sh` 在 `kafka-init` 容器启动时创建（`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`，不自动建）。

---

## 8. 消费语义与可靠性（Phase 9）

这是你「看不懂我改的代码」最集中的地方，单独讲清楚。

### 8.1 `article.tasks` 三级处理链路（Porter / Worker / Retry）

原来单线程的 `consumer.py` 既消费又处理，一旦某条消息的外部调用卡住就会阻塞整条流（见 K1）。Phase 9.5 拆成三级，**每个进程只干一件事、都有超时兜底**：

**① 搬运工 Porter（`worker/consumer.py`，消费组 `article-porters`）**
- 唯一职责：从 `article.tasks` 读消息 → 立刻 `publish` 到 `article.tasks.process` → 转发成功才 `commit`。
- **不处理任何业务逻辑**，不 import `process`、不碰 Gemini/Qdrant/飞书，启动极快几乎不崩。
- 因为只做「转发 + 提交」，无论后续处理多慢或重试多少次，`article.tasks` 的消费进度永远向前，新链接不会被慢消息阻塞。
- 转发失败（未提交）→ Kafka 重投本条，at-least-once。

**② 处理端 Worker（`worker/worker_process.py`，消费组 `article-workers`）**
- 从 `article.tasks.process` 消费，用 `ThreadPoolExecutor`（默认 4 线程）**并发**处理；
- 每条消息在子线程跑 `process()`；成功提交 offset，失败按重试策略处置；
- **连续提交 offset**：按接收顺序从队头提交（保证 at-least-once 无空洞），崩溃重投由 `notes` 幂等去重兜底（最多重复干活、不丢消息）；
- **墙钟超时**：`WORKER_PROCESS_TIMEOUT`（默认 180s）兜底，配合各 stage SDK 超时，单条消息绝不会无限挂死；
- 失败处置（替代旧的进程内 `time.sleep` 重试）：
  - 可重试且 `retry_count < 5`：发到 `article.tasks.retry`，payload 带 `retry_at`（指数退避：2/4/8/16s，上限 60s）；
  - 不可重试 / 达上限：置 `tasks.status='dead'` + 发 `article.tasks.dlq` + 提交 offset（不再无限重投卡死）。

**③ 延迟重试层（`worker/worker_retry.py`，消费组 `article-retry`）**
- Kafka 没有原生延时队列，用「时间戳记录法」：`retry_at` 未到 → 把消息原样重新发回 `article.tasks.retry`（靠 `consumer.poll` 超时自然节流，业务里不 `time.sleep`）；`retry_at` 已到 → 剥掉 `retry_at/retry_count` 后发回 `article.tasks.process` 重新处理。
- 达到上限由 Worker 判断并进 DLQ，不会无限循环。

**各 stage 请求超时（防止无超时挂死）**：`a_fetch` 用 `HTTP_TIMEOUT`(30s) 的 httpx；`b_generate`/embedding 用 `GEMINI_TIMEOUT`(120s) 的 `HttpOptions`；`f_rag` 的 Qdrant 用 `QDRANT_TIMEOUT`(60s)；飞书 client 用 `FEISHU_TIMEOUT_MS`(30000ms)。全部可在 `.env` 覆盖。

> `auto_offset_reset="earliest"` 仅对**无提交位点的新消费组**生效；已有位点的组重启是从「已提交位点」继续。三个消费组（porters/workers/retry）彼此独立。

### 8.2 `feishu.commands` 消费者（`feishu_router.py`）
- **语义**：按 `message_id`（飞书消息 id，也是 Kafka key）做**持久化幂等**。
  - `processed_commands` 表记录每条已处理的 message_id（成功/失败都记）；重放/崩溃前未提交时直接跳过 → 不会向飞书群重复发答案。
- **毒消息**：缺 `chat_id` 无法回复 → 直接进 `feishu.commands.dlq`。
- **重试 / DLQ**（Phase 9）：
  - 瞬时错误（检索/LLM/发消息抖动）重试最多 3 次（指数退避）；
  - 非瞬时错误（权限/scope 类，标记 `9999`/`scope`/`permission`/`access denied`）直接失败；
  - 重试耗尽或不可重试 → 进 `feishu.commands.dlq` + 标记失败 + 提交 offset。

### 8.3 为什么要有 `processed_commands` 自愈合
见 §4 末尾澄清。一句话：migrate 是规范建表入口；Python 那处是防御性冗余，不影响职责划分。

---

## 9. 数据库表

| 表 | 用途 |
|---|---|
| `notes` | 笔记主表（标题/正文 Markdown/标签/摘要/各 sync 状态/rag_status），PG 权威源 |
| `tasks` | 摄取任务（url_hash/source/status/retry_count/last_error），与 notes 1:1 |
| `chunks` | 笔记分块（chunk_type/heading/qdrant_id/向量引用），RAG 检索粒度 |
| `processed_commands` | 飞书命令幂等去重（message_id PK） |
| `outbox` | 发件箱模式，Go 先把「要发 Kafka 的事件」写这里，relay 扫它投递，保证「DB 写入」与「事件发出」最终一致 |

---

## 10. 如何运行（三个终端）

```bash
# 终端1：基础设施
bash ~/kb-capture/scripts/start_infra.sh        # docker compose up（前台，Ctrl+C 停栈）
# 等 kb-postgres Healthy / kb-kafka Healthy 后再继续

# 终端2：Go 服务
bash ~/kb-capture/scripts/start_go.sh           # cd go && go run ./cmd/go-service

# 终端3：Python 五进程（api + router + porter + worker + retry，Ctrl+C 全退）
bash ~/kb-capture/scripts/start_python.sh
```

- `start_python.sh` 给五个进程加 `[API]`/`[ROUTER]`/`[PORTER]`/`[WORKER]`/`[RETRY]` 前缀，并用 `tee` 把日志落盘到 `scripts/.logs/<PREFIX>.log`，崩溃信息可 `cat` 复查。
- 启动顺序建议：infra 先、go 次之、python 最后（python 依赖 PG/Kafka/Qdrant 都已就绪）。

---

## 11. 已知问题 / 待办（下一步）

### K1（已解决 ✅）：`consumer.py` 串行处理 + 外部调用缺超时 → 单条卡住阻塞整条流
已在 Phase 9.5 解决，方案就是本文 §8.1 描述的**三级处理链路 + 各 stage 请求超时 + Worker 墙钟超时**：
- Porter 只转发，消费进度永远向前；
- Worker 线程池并发处理，单条慢不影响其它；
- Gemini / Qdrant / 飞书 / httpx 全部加了请求超时，Worker 再加 `WORKER_PROCESS_TIMEOUT` 墙钟兜底；
- 重试改为 `article.tasks.retry` 时间戳退避，不再用进程内 `time.sleep` 阻塞。

### K2：`ensure_processed_commands` 的日志措辞易误导
日志「✓ processed_commands 表已就绪（缺失则自动创建）」每次都打印，容易让人以为 migrate 没建表。可改为更清晰的措辞（如「ensure ok (已存在/已新建)」）。属小事。

### K3（可选）：前端检索 UI
目前检索只有 API + 飞书命令两种入口，没有 Web 界面。可作为后续增强。

---

## 12. 排查常用命令

```bash
# 看 Kafka 消费组积压（lag）：http://localhost:8090 → Topics → article.tasks / article.tasks.process / feishu.commands → Consumer Groups
# 查幂等表行数
docker exec kb-postgres psql -U kbuser -d kb_capture -c "SELECT count(*) FROM processed_commands;"
# 看 Python 进程日志（崩溃信息落盘处）
cat ~/kb-capture/scripts/.logs/PORTER.log
cat ~/kb-capture/scripts/.logs/WORKER.log
cat ~/kb-capture/scripts/.logs/RETRY.log
cat ~/kb-capture/scripts/.logs/ROUTER.log
# 查 Qdrant 分块
cd ~/kb-capture/python && source venv/bin/activate && python tools/inspect_qdrant.py info
```

---

*文档生成日期：2026-07-17。如代码后续有变动，以 `docs/architecture.md` 与各文件顶部 docstring 为准。*
