**重要声明**:

> 本文档是项目中所有 Kafka Topic 的定义标准。
> 严禁在代码或脚本中硬编码未在此文档中定义的 Topic 名称或配置。
> 任何 Topic 的变更必须先更新此文档，随后执行相应的数据库/配置变更流程。

---

# 1. 命名约定

所有 Topic 必须严格遵循以下命名格式：

## 1.1 业务 Topic

```text
{env}.{domain}.{entity}.{event}.{version}
```

| 参数    | 说明     | 示例                                              |
| ------- | -------- | ------------------------------------------------- |
| env     | 环境标识 | dev, test, prod                                   |
| domain  | 业务域   | tweet‑lib                                         |
| entity  | 实体名称 | url, page, article                                |
| event   | 事件类型 | submitted, fetched, extracted, processed, created |
| version | 版本号   | v1                                                |

## 1.2 死信队列 Topic (DLQ)

```text
{env}.{domain}.{entity}.{event}.{version}.dlq
```

命名规则：在对应的业务 Topic 名称后直接追加 .dlq 后缀。
用途：专门用于存储对应阶段处理失败的消息，以便后续排查或重试。

# 2. 通用配置

除非在个别 Topic 中特殊说明，所有 Topic 默认遵循以下配置标准：
Partitions (分区数): 3
Replication Factor (副本因子): 3
Cleanup Policy (清理策略): delete
Retention.ms (保留时间): 604800000 (7天)
Min.insync.replicas: 2

# 3. Topic 详细定义

## 3.1 URL 提交事件 (入口)

Topic Name: `{env}.tweet-lib.url.submitted.v1`
用途:
用户在飞书群发送 URL 后，Go 服务接收并完成去重/归一化处理，将待处理的 URL 事件放入此 Topic。
Producer: Go Service (Outbox Relay)
Consumer: Python Service (URL Dispatcher)
Payload Schema (JSON):

```json
{
  "article_id": "uuid (v4)",
  "url": "string (canonical, normalized URL)",
  "raw_url": "string (original user input)",
  "user_id": "string (feishu open_id)",
  "submitted_at": "string (ISO8601 datetime)"
}
```

Key: `article_id`

## 3.2 网页抓取请求

Topic Name: `{env}.tweet-lib.url.fetch-requested.v1`
用途:
Python 调度器向抓取 Worker 发送抓取指令。
Producer: Python Service (URL Dispatcher)
Consumer: Python Service (Fetch Worker)
Payload Schema (JSON):

```json
{
  "article_id": "uuid",
  "url": "string",
  "retry_count": "integer (default 0)"
}
```

Key: `article_id`

## 3.3 网页抓取完成

Topic Name: `{env}.tweet-lib.page.fetched.v1`
用途:
抓取 Worker 成功获取网页内容后发送。
Producer: Python Service (Fetch Worker)
Consumer: Python Service (Content Extractor Worker)
Payload Schema (JSON):

```json
{
  "article_id": "uuid",
  "html": "string (raw html content)",
  "snapshot_path": "string (s3/fs path)",
  "meta": {
    "status_code": "integer",
    "final_url": "string",
    "content_type": "string"
  },
  "fetched_at": "string (ISO8601 datetime)"
}
```

Key: `article_id`
🚨 对应死信队列
Topic Name: `{env}.tweet-lib.page.fetched.v1.dlq`
触发条件:
抓取超时。
HTTP 状态码为 4xx/5xx 且重试次数耗尽。
下载内容损坏或大小异常。
Producer: Python Service (Fetch Worker)
Consumer: Alert System / Manual Retry Script

## 3.4 正文提取完成

Topic Name: `{env}.tweet-lib.content.extracted.v1`
用途:
提取 Worker 完成正文清洗和 Markdown 转换后发送。
Producer: Python Service (Content Extractor Worker)
Consumer: Python Service (AI Processing Worker)
Payload Schema (JSON):

```json
{
  "article_id": "uuid",
  "title": "string",
  "author": "string (nullable)",
  "published_at": "string (ISO8601, nullable)",
  "content_markdown": "string (cleaned markdown text)",
  "content_full_text": "string (plain text)",
  "extracted_at": "string (ISO8601 datetime)"
}
```

Key: `article_id`
🚨 对应死信队列
Topic Name: `{env}.tweet-lib.content.extracted.v1.dlq`
触发条件:
HTML 解析失败（如文档结构严重损坏）。
正文提取算法未找到有效正文内容。
Producer: Python Service (Content Extractor Worker)
Consumer: Alert System / Manual Retry Script

## 3.5 文章 AI 处理完成

Topic Name: `{env}.tweet-lib.article.processed.v1`
用途:
AI Worker 完成摘要生成、分类、笔记重写后发送。
Producer: Python Service (AI Processing Worker)
Consumer: Python Service (Asset Writer Worker)
Payload Schema (JSON):

```json
{
  "article_id": "uuid",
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
Topic Name: `{env}.tweet-lib.article.processed.v1.dlq`
触发条件:
LLM API 调用失败（超时、限流、Key 额度不足）。
LLM 返回内容格式无法解析（JSON 解析失败）。
敏感内容拦截或安全策略触发。
Producer: Python Service (AI Processing Worker)
Consumer: Alert System / Manual Retry Script

## 3.6 知识资产已创建 (出口)

Topic Name: `{env}.tweet-lib.article.created.v1`
用途:
资产写入 Worker 完成数据库持久化后发布。标志着处理流程成功结束。
Producer: Python Service (Asset Writer Worker)
Consumer: Notification Service, Search Indexer
Payload Schema (JSON):

```json
{
  "article_id": "uuid",
  "asset_id": "uuid",
  "user_id": "string",
  "title": "string",
  "created_at": "string (ISO8601 datetime)"
}
```

Key: `asset_id`
🚨 对应死信队列
Topic Name: `{env}.tweet-lib.article.created.v1.dlq`
触发条件:
数据库连接失败。
数据库唯一索引冲突（极端情况下的幂等性问题）。
存储服务（如 S3）写入失败。
Producer: Python Service (Asset Writer Worker)
Consumer: Alert System / Manual Retry Script
