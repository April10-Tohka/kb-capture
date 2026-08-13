**重要声明**:

> 本文档是项目中所有 Kafka Topic 的定义标准。
> 严禁在代码或脚本中硬编码未在此文档中定义的 Topic 名称或配置。
> 任何 Topic 的变更必须先更新此文档，随后执行相应的数据库/配置变更流程。
> 涉及代码引用的变更，必须同步以下位置：
>
> - `go/internal/kafkaio/topics.go`（Go 网关侧 topic 常量）
> - `deploy/kafka/init-topics.sh`（Topic 创建脚本）

---

# 1. 命名约定

所有 Topic 必须严格遵循以下命名格式：

## 1.1 业务 Topic

```text
{env}.{domain}.{entity}.{event}.{version}
```

| 参数    | 说明     | 示例                                                                         |
| ------- | -------- | ---------------------------------------------------------------------------- |
| env     | 环境标识 | dev, test, prod                                                              |
| domain  | 业务域   | kb-lib（个人技术图书馆）                                                     |
| entity  | 实体名称 | article（处理管道的根实体，管道内统一使用）                                  |
| event   | 事件类型 | submitted, fetch-requested, fetched, extracted, processed, created, rejected |
| version | 版本号   | v1                                                                           |

> **实体统一约定**：本管道以 Article（文章请求）为根实体（对应数据库 `articles` 表）。
> 所有阶段事件统一使用实体名 `article`，不再混用 url / page / content 等实体名，
> 避免同一篇文章在多个实体名之间跳转造成认知混乱。`articles.id` 即管道中的 `article_id`。

## 1.2 死信队列 Topic (DLQ)

```text
{env}.{domain}.{entity}.{event}.{version}.dlq
```

命名规则：在对应的业务 Topic 名称后直接追加 .dlq 后缀。
用途：专门用于存储对应阶段处理失败的消息，以便后续排查或重试。

# 2. 通用配置

所有 Topic 默认遵循以下配置标准：
Partitions (分区数): 1
Replication Factor (副本因子): 1
Cleanup Policy (清理策略): delete
Retention.ms (保留时间): 604800000 (7天)
Min.insync.replicas: 1

# 3. Topic 详细定义

## 3.1 URL 提交事件 (入口)

Topic Name: `{env}.kb-lib.article.submitted.v1`
用途:
用户在飞书群发送 URL 后，Go 服务接收并完成去重/归一化处理，将待处理的 URL 事件放入此 Topic。
Producer: Go Service (Outbox Relay)
Consumer: Python Service (URL Dispatcher)
Payload Schema (JSON):

```json
{
  "article_id": "string (uuid v4, 由 Go 生成, 即 articles.id, 全管道 key)",
  "url": "string (canonical, normalized URL)",
  "raw_url": "string (original user input)",
  "user_id": "string (feishu open_id)",
  "submitted_at": "string (ISO8601 datetime)",
  "source": {
    "channel": "string (固定 'feishu')",
    "chat_id": "string (可选, 来源群)",
    "message_id": "string (可选, 来源消息)"
  }
}
```

Key: `article_id`

> 可靠性说明：Go 在**同一本地事务**内完成「URL 冷却去重(url_seen) + 创建 articles 行(status='pending')
>
> - 写入 outbox_events」，随后由 relay 异步投递到本 Topic，保证消息不丢失（Transactional Outbox）。
>   `article_id` 由 Go 生成并作为 articles 主键与 outbox message_key。

🚨 对应死信队列
Topic Name: `{env}.kb-lib.article.submitted.v1.dlq`
触发条件:
消息反序列化失败 / 毒消息。
Dispatcher 更新文章状态或派发抓取任务失败且重试耗尽。
Producer: Python Service (URL Dispatcher)
Consumer: Alert System / Manual Retry Script

## 3.2 网页抓取请求

Topic Name: `{env}.kb-lib.article.fetch-requested.v1`
用途:
Python 调度器向抓取 Worker 发送抓取指令。
Producer: Python Service (URL Dispatcher)
Consumer: Python Service (Fetch Worker)
Payload Schema (JSON):

```json
{
  "article_id": "string (uuid)",
  "url": "string",
  "retry_count": "integer (default 0)"
}
```

Key: `article_id`
🚨 对应死信队列
Topic Name: `{env}.kb-lib.article.fetch-requested.v1.dlq`
触发条件:
Fetch Worker 无法调度抓取（如文章状态异常、URL 非法）且重试耗尽。
消息损坏无法解析。
Producer: Python Service (Fetch Worker)
Consumer: Alert System / Manual Retry Script

## 3.3 网页抓取完成

Topic Name: `{env}.kb-lib.article.fetched.v1`
用途:
抓取 Worker 成功获取网页内容并保存快照后发送。原始 HTML 已落盘，消息只携带快照路径与抓取元信息，
Extractor 从 `snapshot_path` 读取原始 HTML 进行正文提取。
Producer: Python Service (Fetch Worker)
Consumer: Python Service (Content Extractor Worker)
Payload Schema (JSON):

```json
{
  "article_id": "string (uuid)",
  "snapshot_path": "string (raw.html 存储路径, s3/本地 fs, 含 snapshot/meta.json)",
  "meta": {
    "status_code": "integer",
    "final_url": "string",
    "content_type": "string",
    "content_length": "integer (可选)"
  },
  "fetched_at": "string (ISO8601 datetime)"
}
```

Key: `article_id`

> 正文内联说明：原始 HTML 体积不可控，禁止整体内联进消息体；快照以 `snapshot/raw.html` 形式
> 持久化于 `snapshot_path`，消息内仅保留路径（见 §5）。
> 🚨 对应死信队列
> Topic Name: `{env}.kb-lib.article.fetched.v1.dlq`
> 触发条件:
> 抓取超时。
> HTTP 状态码为 4xx/5xx 且重试次数耗尽。
> 下载内容损坏或大小异常。
> Producer: Python Service (Fetch Worker)
> Consumer: Alert System / Manual Retry Script

## 3.4 正文提取完成

Topic Name: `{env}.kb-lib.article.extracted.v1`
用途:
提取 Worker 完成正文清洗和 Markdown 转换后发送。
Producer: Python Service (Content Extractor Worker)
Consumer: Python Service (AI Processing Worker)
Payload Schema (JSON):

```json
{
  "article_id": "string (uuid)",
  "title": "string",
  "author": "string (nullable)",
  "published_at": "string (ISO8601, nullable)",
  "content_markdown": "string (cleaned markdown text)",
  "content_full_text": "string (plain text)",
  "extracted_at": "string (ISO8601 datetime)"
}
```

Key: `article_id`

> 文章有效性的判定与 `rejected` 事件由 Extractor 在此阶段再次确认：若正文为空或明显非文章内容，
> 应发布 3.7 `rejected` 事件并终止，而非继续投递本 Topic。
> 🚨 对应死信队列
> Topic Name: `{env}.kb-lib.article.extracted.v1.dlq`
> 触发条件:
> HTML 解析失败（如文档结构严重损坏）。
> 正文提取算法异常且重试耗尽。
> Producer: Python Service (Content Extractor Worker)
> Consumer: Alert System / Manual Retry Script

## 3.5 文章 AI 处理完成

Topic Name: `{env}.kb-lib.article.processed.v1`
用途:
AI Worker 完成摘要生成、分类、笔记重写后发送。
本消息是**自包含的「资产写入命令」**：除了 AI 结果，还透传了 Asset Writer 落库所需的全部字段
（元数据 + 清洗后全文），Asset Writer 只消费本 Topic 即可完成写入，无需回查 `extracted`。
Producer: Python Service (AI Processing Worker)
Consumer: Python Service (Asset Writer Worker)
Payload Schema (JSON):

```json
{
  "article_id": "string (uuid)",
  "original_url": "string (canonical URL, 来自 submitted.url)",
  "title": "string",
  "author": "string (nullable)",
  "published_at": "string (ISO8601, nullable)",
  "content_full_text": "string (cleaned full text, 自 extracted 透传)",
  "ai_summary": "string",
  "category": "string",
  "tags": ["string"],
  "core_points": ["string"],
  "note_content": "string (AI restructured markdown note)",
  "processed_at": "string (ISO8601 datetime)"
}
```

Key: `article_id`
🚨 对应死信队列
Topic Name: `{env}.kb-lib.article.processed.v1.dlq`
触发条件:
LLM API 调用失败（超时、限流、Key 额度不足）且重试耗尽。
LLM 返回内容格式无法解析（JSON 解析失败）。
敏感内容拦截或安全策略触发。
Producer: Python Service (AI Processing Worker)
Consumer: Alert System / Manual Retry Script

## 3.6 知识资产已创建 (出口)

Topic Name: `{env}.kb-lib.article.created.v1`
用途:
资产写入 Worker 完成文章落盘（article.md / metadata.json / snapshot）与数据库持久化后发布。
标志着处理流程成功结束。
Producer: Python Service (Asset Writer Worker)
Consumer: Notification Service, Search Indexer
Payload Schema (JSON):

```json
{
  "article_id": "string (uuid)",
  "asset_id": "string (uuid, 即 article_assets.id)",
  "user_id": "string",
  "title": "string",
  "created_at": "string (ISO8601 datetime)"
}
```

Key: `article_id`（与全管道一致）
🚨 对应死信队列
Topic Name: `{env}.kb-lib.article.created.v1.dlq`
触发条件:
数据库连接失败。
数据库唯一索引冲突（极端情况下的幂等性问题）。
存储服务（如 S3 / 本地 fs）写入失败。
Producer: Python Service (Asset Writer Worker)
Consumer: Alert System / Manual Retry Script

## 3.7 文章判定无效 (终结态)

Topic Name: `{env}.kb-lib.article.rejected.v1`
用途:
页面抓取成功（HTTP 200）但被判定为非有效文章（登录墙、JS 空页、图片页、付费墙、
提取后正文为空等），或提取阶段确认无有效正文。属于**正常的终结态判定**，非可重试错误，
因此不设 DLQ。
Producer: Python Service (Fetch Worker / Content Extractor Worker)
Consumer: Notification Service, Status Updater（将 articles.status 置为 `invalid`）
Payload Schema (JSON):

```json
{
  "article_id": "string (uuid)",
  "url": "string",
  "reason": "string (枚举: not_article / login_required / empty_content / unsupported_type / paywall)",
  "detail": "string (nullable, 补充说明)",
  "rejected_at": "string (ISO8601 datetime)"
}
```

Key: `article_id`

# 4. 处理管道总览与状态流转

下表将产品流程（提交 → 抓取 → 快照 → 提取 → 有效性判定 → 元数据 → AI 整理 → 资产落库）映射到
Topic 链与 `articles.status` 状态机（与 `contracts/database/database_schema.md` §0 一一对应）：

| 阶段         | 事件 Topic                                | Producer                 | Consumer                      | articles.status          |
| :----------- | :---------------------------------------- | :----------------------- | :---------------------------- | :----------------------- |
| 提交         | `{env}.kb-lib.article.submitted.v1`       | Go（Outbox Relay）       | Python URL Dispatcher         | `pending`（Go 建行）     |
| 抓取调度     | `{env}.kb-lib.article.fetch-requested.v1` | URL Dispatcher           | Fetch Worker                  | `pending`→`fetching`     |
| 抓取完成     | `{env}.kb-lib.article.fetched.v1`         | Fetch Worker             | Content Extractor Worker      | `fetching`               |
| 无效判定     | `{env}.kb-lib.article.rejected.v1`        | Fetch Worker / Extractor | Notification / Status Updater | `invalid`（终结态）      |
| 正文提取     | `{env}.kb-lib.article.extracted.v1`       | Content Extractor Worker | AI Processing Worker          | `fetching`→`extracted`   |
| AI 处理      | `{env}.kb-lib.article.processed.v1`       | AI Processing Worker     | Asset Writer Worker           | `extracted`→`processing` |
| 资产创建     | `{env}.kb-lib.article.created.v1`         | Asset Writer Worker      | Notification / Search Indexer | `processing`→`completed` |
| 失败重试耗尽 | 各阶段 `.dlq`                             | 各 Worker                | Alert / Manual Retry          | `failed`（终结态）       |

# 5. 消息体大小与内容存储说明

- **大文件禁止内联**：原始 HTML、网页快照等体积不可控的内容，抓取阶段必须落盘
  （`snapshot_path`，内容为 `snapshot/raw.html` + `snapshot/meta.json`），消息只传路径。
- **正文以内联传递**：`extracted` / `processed` 中的正文（markdown / full text）以内联字符串传递，
  个人图书馆单篇通常 < 1MB 可接受。
- **超限处理**：若单篇正文超过约 900KB，应将正文落盘并以路径传递，同时相应调大 Kafka
  `message.max.bytes`，避免触发默认 1MB 上限。
- **最终资产目录**：Asset 固定落盘于 `{article_path}/`（= `articles.article_path`）：
  `article.md`（AI 笔记）、`metadata.json`（文章元数据）、`snapshot/raw.html`、`snapshot/meta.json`。

# 6. 一致性要求

- 新增 / 改名 / 删除 Topic 必须先修改本文档，再同步 `deploy/kafka/init-topics.sh` 与
  `go/internal/kafkaio/topics.go`、Python 侧 topic 常量。
- 本文档的管道阶段与 `contracts/database/database_schema.md` 中 `articles.status` 状态机一一对应。
- 历史遗留的 `rag.*` / `article.tasks.*` / `feishu.*` topic（旧 RAG 设计）不属于本文档定义范围，
  在新管道上线后应从 `deploy/kafka/init-topics.sh` 中移除。
