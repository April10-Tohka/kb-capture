> **重要声明**
> 本文档定义了项目核心数据库的表结构。
> 所有数据库变更（DDL）必须以此文档为基准。数据库迁移脚本应据此生成。
> 本文档与 `contracts/kafka/kafka_topics.md` 中的处理管道一一对应；`articles.status` 状态机见 §0。

---

# 0. 状态机总览（articles.status ↔ Kafka 事件）

| status       | 含义                         | 触发事件（Kafka）                                    | 归属阶段         |
| :----------- | :--------------------------- | :--------------------------------------------------- | :--------------- |
| `pending`    | 已提交待分发                 | `kb-lib.article.submitted.v1`（Go 创建文章行时写入） | Go 网关          |
| `fetching`   | 抓取中                       | `kb-lib.article.fetch-requested.v1`                  | Python 抓取      |
| `extracted`  | 正文已提取                   | `kb-lib.article.extracted.v1`                        | Python 提取      |
| `processing` | AI 处理中                    | `kb-lib.article.processed.v1`                        | Python AI        |
| `completed`  | 资产已创建                   | `kb-lib.article.created.v1`                          | Python 资产写入  |
| `invalid`    | 判定为无效文章（终结态）     | `kb-lib.article.rejected.v1`                         | Python 抓取/提取 |
| `failed`     | 处理失败、重试耗尽（终结态） | 各阶段 `.dlq`                                        | 各阶段           |

> 说明：
>
> - `invalid` / `failed` 为终结态，不再进入后续管道。
> - `failed` 由告警/人工介入后决定重试或归档；`invalid` 为正常判定结果，仅记录 `error_message` 原因。
> - 状态字段存字符串，枚举值以上表为准；代码中不得出现未列出的状态值。

---

# articles 文章请求主表

## 元信息

- **描述**：文章请求的主表，记录用户提交的原始URL和整体处理状态。是整个处理流程的根实体。
- **引擎**：PostgreSQL
- **说明**：Go 网关在「URL 判重 + 写 outbox」的**同一本地事务**内创建本表行（status='pending'）。
  `id` 同时作为 Kafka 管道中的 `article_id`（所有 topic 的 key 与 outbox 的 message_key）。

## 字段定义

| 字段名              | 类型          | 是否 null | 默认值            | 注释                                                                                |
| :------------------ | :------------ | :-------- | :---------------- | :---------------------------------------------------------------------------------- |
| id                  | UUID          | false     | gen_random_uuid() | 主键，同时作为管道 article_id                                                       |
| url                 | VARCHAR(2048) | false     |                   | 归一化后的URL（去除跟踪参数、统一协议域名）                                         |
| raw_url             | VARCHAR(2048) | false     |                   | 用户原始输入的URL                                                                   |
| user_id             | VARCHAR(64)   | false     |                   | 飞书用户 Open ID                                                                    |
| status              | VARCHAR(32)   | false     | 'pending'         | 处理状态（见 §0：pending/fetching/extracted/processing/completed/invalid/failed）   |
| error_message       | TEXT          | true      | null              | 失败/无效原因记录（终结态 invalid/failed 时的原因）                                 |
| retry_count         | INTEGER       | false     | 0                 | 重试次数                                                                            |
| snapshot_path       | TEXT          | true      | null              | 原始网页快照 raw.html 的存储路径（抓取阶段写入，含 snapshot/meta.json）             |
| article_path        | TEXT          | true      | null              | Article Asset 所在目录，如 `data/library/articles/{article_id}`（资产写入阶段设置） |
| ai_metadata_version | INTEGER       | false     | 1                 | AI 知识整理版本（未来重新生成时递增）                                               |
| ai_generated_at     | TIMESTAMPTZ   | true      | null              | Article Asset 就绪时间（P0 成功标志）                                               |
| processed_at        | TIMESTAMPTZ   | true      | null              | 实际处理完成时间                                                                    |
| created_at          | TIMESTAMPTZ   | false     | NOW()             | 创建时间（收藏时间）                                                                |
| updated_at          | TIMESTAMPTZ   | false     | NOW()             | 更新时间                                                                            |

## 索引

- PRIMARY KEY (`id`)
- UNIQUE INDEX `uk_url` (`url`) - _防止同一篇文章重复形成资产（与 Go 侧 url_seen 冷却去重互补）_
- INDEX `idx_user_id` (`user_id`)
- INDEX `idx_status` (`status`) - _便于按状态轮询/排查_

---

# url_seen URL 去重表（Go 网关侧）

## 元信息

- **描述**：Go 网关在入队时执行的「冷却窗口去重」判定表。与 `articles.uk_url`（防止重复资产）互补：
  本表在 URL 进入管道**之前**做去重，冷却期内重复提交的 URL 不再触发管道。
- **引擎**：PostgreSQL

## 字段定义

| 字段名           | 类型        | 是否 null | 默认值 | 注释                                 |
| :--------------- | :---------- | :-------- | :----- | :----------------------------------- |
| url              | TEXT        | false     |        | 主键，归一化后的 URL                 |
| first_seen_at    | TIMESTAMPTZ | false     | NOW()  | 首次见到该 URL 的时间                |
| last_enqueued_at | TIMESTAMPTZ | false     | NOW()  | 最近一次成功入队时间（冷却判定依据） |
| seen_count       | INTEGER     | false     | 1      | 累计见到次数                         |

## 索引

- PRIMARY KEY (`url`)

---

# outbox_events 事务发件箱表（Go 网关侧）

## 元信息

- **描述**：Transactional Outbox。Go 在「判重 + 创建 articles 行」的**同一本地事务**内写入待发送事件，
  relay 后台循环异步投递到 Kafka，保证消息不丢失（本地事务提交即承诺最终投递）。
- **引擎**：PostgreSQL

## 字段定义

| 字段名      | 类型        | 是否 null | 默认值    | 注释                                                               |
| :---------- | :---------- | :-------- | :-------- | :----------------------------------------------------------------- |
| id          | BIGSERIAL   | false     |           | 主键，自增                                                         |
| topic       | TEXT        | false     |           | 目标 Kafka topic（当前固定为 `{env}.kb-lib.article.submitted.v1`） |
| message_key | TEXT        | false     |           | Kafka key（= article_id）                                          |
| payload     | JSONB       | false     |           | 消息体（submitted 事件的完整 JSON）                                |
| status      | VARCHAR(32) | false     | 'pending' | pending / sent / failed                                            |
| retry_count | INTEGER     | false     | 0         | 投递失败重试次数（超阈值不丢弃、保持 pending）                     |
| last_error  | TEXT        | true      | null      | 最近一次投递错误                                                   |
| created_at  | TIMESTAMPTZ | false     | NOW()     | 创建时间                                                           |
| sent_at     | TIMESTAMPTZ | true      | null      | 投递成功时间                                                       |

## 索引

- PRIMARY KEY (`id`)
- PARTIAL INDEX `idx_outbox_pending` (`id`) WHERE status='pending' - _relay 轮询 pending 行_

---

# article_processing_logs 处理流程日志表

## 元信息

- **描述**：处理流程日志表，记录每个处理阶段的详细信息，便于追踪和调试。支持追加写，不频繁更新。
- **引擎**：PostgreSQL
- **说明**：`stage` 与 `contracts/kafka/kafka_topics.md` 的阶段一一对应
  （submitted / fetch_requested / fetched / rejected / extracted / processed / created / dlq）。
  各阶段 `.dlq` 的消费方应将失败原因追加写入本表（stage=对应阶段，status='failed'）。

## 字段定义

| 字段名        | 类型        | 是否 null | 默认值            | 注释                         |
| :------------ | :---------- | :-------- | :---------------- | :--------------------------- |
| id            | UUID        | false     | gen_random_uuid() | 主键                         |
| article_id    | UUID        | false     |                   | 关联到文章主表 (articles.id) |
| stage         | VARCHAR(32) | false     |                   | 处理阶段                     |
| status        | VARCHAR(32) | false     |                   | 阶段状态                     |
| input_data    | JSONB       | true      | null              | 阶段输入数据（或元数据引用） |
| output_data   | JSONB       | true      | null              | 阶段输出数据（或结果引用）   |
| error_message | TEXT        | true      | null              | 错误堆栈或信息               |
| started_at    | TIMESTAMPTZ | false     | NOW()             | 阶段开始时间                 |
| completed_at  | TIMESTAMPTZ | true      | null              | 阶段结束时间                 |
| created_at    | TIMESTAMPTZ | false     | NOW()             | 日志记录创建时间             |

## 索引

- PRIMARY KEY (`id`)
- INDEX `idx_article_id` (`article_id`)
- INDEX `idx_stage` (`stage`)

---

# article_assets 知识资产表

## 元信息

- **描述**：最终生成的知识资产表，用户真正阅读和查询的“图书馆”馆藏。存储结构化后的AI处理结果。
- **引擎**：PostgreSQL
- **说明**：资产文件（article.md / metadata.json / snapshot）落盘于 `articles.article_path`；
  本表为资产元数据的读模型，与 `articles` 一对一（`uk_article_id`）。
  如需展示原始网页快照，可经 `article_id` JOIN `articles.snapshot_path`。

## 字段定义

| 字段名       | 类型          | 是否 null | 默认值            | 注释                                                     |
| :----------- | :------------ | :-------- | :---------------- | :------------------------------------------------------- |
| id           | UUID          | false     | gen_random_uuid() | 主键，资产唯一标识                                       |
| article_id   | UUID          | false     |                   | 关联到文章主表 (articles.id)                             |
| title        | VARCHAR(512)  | true      | null              | 文章标题                                                 |
| author       | VARCHAR(128)  | true      | null              | 作者                                                     |
| published_at | DATE          | true      | null              | 文章发布日期                                             |
| saved_at     | TIMESTAMPTZ   | false     | NOW()             | 收藏时间                                                 |
| original_url | VARCHAR(2048) | true      | null              | 原始链接                                                 |
| summary      | TEXT          | true      | null              | AI 摘要                                                  |
| category     | VARCHAR(64)   | true      | null              | 技术分类                                                 |
| core_points  | JSONB         | true      | null              | 核心知识点                                               |
| note_content | TEXT          | true      | null              | AI 重新整理后的知识笔记                                  |
| full_text    | TEXT          | true      | null              | 清洗后的原文全文（可能较大，建议外部存储时改为路径引用） |
| created_at   | TIMESTAMPTZ   | false     | NOW()             | 创建时间                                                 |
| updated_at   | TIMESTAMPTZ   | false     | NOW()             | 更新时间                                                 |

## 索引

- PRIMARY KEY (`id`)
- UNIQUE INDEX `uk_article_id` (`article_id`) - _与主表一对一关系_
- INDEX `idx_category` (`category`) - _用于分类筛选_
- INDEX `idx_created_at` (`created_at`) - _用于按时间排序浏览_

---

# article_tags 标签表

## 元信息

- **描述**：标签表，实现资产与标签的多对多关系。
- **引擎**：PostgreSQL

## 字段定义

| 字段名     | 类型        | 是否 null | 默认值            | 注释                             |
| :--------- | :---------- | :-------- | :---------------- | :------------------------------- |
| id         | UUID        | false     | gen_random_uuid() | 主键                             |
| asset_id   | UUID        | false     |                   | 关联到资产表 (article_assets.id) |
| name       | VARCHAR(64) | false     |                   | 标签名称（如 “数据库”, “内核”）  |
| created_at | TIMESTAMPTZ | false     | NOW()             | 创建时间                         |

## 索引

- PRIMARY KEY (`id`)
- UNIQUE INDEX `uk_asset_name` (`asset_id`, `name`) - _防止同一资产重复打同一标签_
- INDEX `idx_asset_id` (`asset_id`)
- INDEX `idx_name` (`name`)

---

# article_categories 分类表

## 元信息

- **描述**：分类表，用于对知识笔记进行分类管理。系统级字典或用户自定义分类。
- **引擎**：PostgreSQL

## 字段定义

| 字段名      | 类型         | 是否 null | 默认值            | 注释                      |
| :---------- | :----------- | :-------- | :---------------- | :------------------------ |
| id          | UUID         | false     | gen_random_uuid() | 主键                      |
| name        | VARCHAR(64)  | false     |                   | 分类名称（如 “后端架构”） |
| description | VARCHAR(255) | true      | null              | 分类描述                  |
| created_at  | TIMESTAMPTZ  | false     | NOW()             | 创建时间                  |
| updated_at  | TIMESTAMPTZ  | false     | NOW()             | 更新时间                  |

## 索引

- PRIMARY KEY (`id`)
- UNIQUE INDEX `uk_name` (`name`) - _分类名唯一_
