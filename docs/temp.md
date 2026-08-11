先说明一个基于你现有设计的重要调整：

你现在的离线链路是：

```text
URL
 ↓
Fetcher
 ↓
HTML Snapshot
 ↓
Extractor
 ↓
Markdown
 ↓
Chunk
 ↓
Embedding
 ↓
Qdrant
```

其中 Extractor 当前主要负责“网页 → Markdown → Chunk”，而且现有 `url_state` 已经记录了 `content_hash/title/published_time/lang/raw_html_path` 等信息。

**P0 需要在 Extractor 后面增加一个明确的 `Knowledge Article Generator` 阶段。**

最终变成：

```text
URL
 │
 ▼
Fetcher
 │
 ├──────────────→ snapshot/raw.html
 │
 ▼
Extractor
 │
 └──────────────→ normalized source markdown
 │
 ▼
Knowledge Article Generator
 │
 ├── AI Summary
 ├── Category
 ├── Tags
 ├── Concepts
 ├── Knowledge Notes
 └── Metadata
 │
 ├──────────────→ article.md
 └──────────────→ metadata.json
 │
 ▼
Chunk / Embedding
 │
 ▼
Qdrant
```

这样 P0 和 P1 的关系就非常清楚了。

---

# 一、P0 最终目录结构

我建议正式采用：

```text
data/
└── library/
    └── articles/
        └── {article_id}/
            ├── article.md
            ├── metadata.json
            └── snapshot/
                ├── raw.html
                └── meta.json
```

例如：

```text
data/
└── library/
    └── articles/
        └── 01K2ABCXYZ123/
            ├── article.md
            ├── metadata.json
            └── snapshot/
                ├── raw.html
                └── meta.json
```

这里的 `{article_id}` **不要使用标题，也不要使用 URL 本身**。

建议使用 UUID/ULID。

我更倾向 ULID：

```text
01K2ABCXYZ123456789
```

因为：

- 唯一
- 文件系统安全
- 可排序
- 不依赖 URL
- 不依赖标题
- 标题改变不会影响 article identity

---

# 二、为什么不直接用 URL Hash 做 Article ID？

你现在的 snapshot 已经使用：

```text
sha256(url)[:16]
```

作为文件名，这个设计是合理的，文档也明确这么设计来避免 URL 特殊字符和超长路径问题。

但我建议：

```text
snapshot/raw.html
```

和：

```text
article_id
```

不要绑定成同一个概念。

因为：

```text
URL identity
≠
Article identity
≠
Snapshot identity
```

例如未来可能出现：

```text
同一个 URL
    ↓
2026-08-01 snapshot
    ↓
内容 A

2026-10-01 snapshot
    ↓
内容 B
```

所以：

- `article_id`：这篇收藏资料是谁
- `content_hash`：当前正文版本是谁
- snapshot：某一次抓取结果

这是更干净的数据模型。

---

# 三、`article.md` 是 P0 的核心产品资产

这里我们确定一个原则：

> **Markdown 不是网页正文的简单转码，而是一份 AI 整理后的个人学习笔记。**

所以 `article.md` 应该有三个区域：

```text
AI 知识整理
      ↓
原文全文
      ↓
原文链接
```

我建议 V1：

```markdown
---
schema_version: 1
article_id: 01K2ABCXYZ123
---

# 深入理解 Kafka Exactly Once

> **作者**：张三  
> **发布时间**：2026-03-12  
> **收藏时间**：2026-08-11  
> **原文**：https://xxx.com/article

## AI 摘要

本文主要介绍 Kafka Exactly Once Semantics 的实现原理，
重点讨论幂等 Producer、Transaction、Transaction Coordinator
以及 Consumer Offset 之间的关系。

## 核心知识点

- Exactly Once Semantics
- Idempotent Producer
- Kafka Transaction
- Transaction Coordinator
- Consumer Offset

## 技术标签

`Kafka` `Distributed System` `Transaction`

## 知识整理

### 1. Kafka Exactly Once 是什么

...

### 2. 为什么需要 Exactly Once

...

### 3. Kafka 如何实现 Exactly Once

...

### 4. Producer 与 Transaction 的关系

...

### 5. Consumer Offset 如何参与事务

...

## 我的资料信息

- Category: distributed-system
- Tags: kafka, transaction, exactly-once
- 来源: blog

---

# 原文全文

> 以下内容为收藏时抓取并清洗后的原文。

## Introduction

...

## Exactly Once Semantics

...

## ...
```

---

# 四、这里最重要的是“知识整理”和“原文全文”必须严格区分

这点我建议作为 P0 的产品规则写死。

### AI 知识整理

允许：

- 重组文章结构
- 合并重复内容
- 提炼概念
- 给章节加标题
- 提炼技术原理
- 总结代码作用
- 总结作者观点
- 提取关键结论

但是：

> **不能把 AI 自己知道的知识伪装成原作者写的内容。**

因此：

```markdown
## 知识整理
```

明确是：

> AI 对文章的理解。

而：

```markdown
# 原文全文
```

明确是：

> 收藏时抓取的原文内容。

这个边界非常重要。

---

# 五、AI 知识整理应该做到什么程度？

这里我建议不要让 LLM 做“重新写一篇文章”。

目标应该是：

> **让未来的你在 1～3 分钟内重新理解这篇文章。**

所以 AI 输出重点应该是：

### 1. 文章讲什么

```text
AI Summary
```

### 2. 为什么讲

```text
Problem / Motivation
```

### 3. 讲了什么

```text
Key Concepts
```

### 4. 怎么实现

```text
Mechanism / Architecture
```

### 5. 作者得出的结论

```text
Key Takeaways
```

### 6. 有什么代码/配置/架构

```text
Implementation Details
```

但这些 section **不应该强制全部出现**。

例如一篇纯观点型 Twitter 长文：

```markdown
## 知识整理

### 核心观点

...

### 作者的论证

...
```

而一篇源码分析：

```markdown
## 知识整理

### 核心原理

...

### 源码执行流程

...

### 关键代码

...
```

所以我建议：

> **定义固定目标，不定义死板的固定章节。**

---

# 六、AI Article Generator 的输入

不要直接把整个 HTML 给 Gemini。

应该：

```text
raw.html
   ↓
Extractor
   ↓
clean_markdown
   ↓
AI Article Generator
```

输入至少包含：

```json
{
  "title": "...",
  "author": "...",
  "published_at": "...",
  "url": "...",
  "language": "zh",
  "content": "清洗后的 Markdown 正文"
}
```

这样 AI 面对的是：

> **文章正文**

而不是网页：

```text
导航
广告
评论
推荐文章
Footer
Cookie
```

你现有 Extractor 已经采用 `trafilatura → readability-lxml` 的 Markdown 提取策略，这部分可以直接作为 AI 阶段的上游。

---

# 七、AI 输出必须使用 Structured Output

不要：

```text
LLM → 一大段 Markdown
```

然后再靠正则解析。

建议：

```python
class KnowledgeArticle(BaseModel):
    title: str
    summary: str
    category: str
    tags: list[str]
    concepts: list[str]
    knowledge_notes: str
```

AI：

```text
文章正文
 ↓
Gemini
 ↓
KnowledgeArticle
```

然后你的程序自己负责：

```text
KnowledgeArticle
 ↓
article.md
metadata.json
```

这样 Markdown 格式完全由你的程序控制。

---

# 八、Category / Tag / Concept V1 正式定义

我建议现在就确定。

## Category

**受控词表。**

例如第一版：

```text
database
distributed-system
programming-language
operating-system
network
system-design
kubernetes
cloud-native
devops
ai
machine-learning
security
frontend
backend
software-engineering
other
```

一篇文章：

```json
"category": "database"
```

**只能一个。**

如果 AI 无法判断：

```text
"category": "other"
```

以后再人工调整词表。

---

# 九、Tag

Tag 是：

> **文章涉及的技术/领域关键词。**

例如：

```json
"tags": [
  "kafka",
  "transaction",
  "message-queue",
  "exactly-once"
]
```

规则：

- 允许多个
- 尽量使用规范化名称
- 不追求数量
- 建议 3～8 个
- 不要生成“技术文章”“后端开发”这种无意义标签

---

# 十、Concept

Concept 是：

> **文章真正解释、分析或者讨论的技术概念。**

例如：

```json
"concepts": [
  "idempotent-producer",
  "transaction-coordinator",
  "consumer-offset",
  "exactly-once-semantics"
]
```

它和 Tag 的区别：

```text
Tag
=
这篇文章和什么有关？

Concept
=
这篇文章具体讲了什么？
```

这个字段虽然 P0 暂时不用来搜索，但我建议现在就保存。

因为它实际上是未来 P1 非常有价值的检索字段。

---

# 十一、`metadata.json` V1

我建议最终采用这个版本：

```json
{
  "schema_version": 1,
  "article_id": "01K2ABCXYZ123",

  "source": {
    "url": "https://xxx.com/article",
    "source_type": "blog",
    "final_url": "https://xxx.com/article"
  },

  "content": {
    "title": "深入理解 Kafka Exactly Once",
    "author": "张三",
    "published_at": "2026-03-12T00:00:00Z",
    "language": "zh",
    "content_hash": "sha256:xxxx"
  },

  "ai": {
    "summary": "本文主要介绍 Kafka Exactly Once...",
    "category": "distributed-system",
    "tags": ["kafka", "transaction", "exactly-once"],
    "concepts": [
      "idempotent-producer",
      "transaction-coordinator",
      "consumer-offset",
      "exactly-once-semantics"
    ],
    "model": "gemini-2.5-pro"
  },

  "collection": {
    "saved_at": "2026-08-11T15:30:00+09:00",
    "saved_from": "feishu"
  },

  "snapshot": {
    "path": "snapshot/raw.html",
    "meta_path": "snapshot/meta.json"
  }
}
```

这里 `ai.model` 我建议保留。

因为：

```text
今天 Gemini 2.5
未来 Gemini 3
```

如果以后重新生成 AI 知识整理，你需要知道：

> 这份知识笔记是哪个模型生成的。

---

# 十二、`snapshot/meta.json`

这个文件只记录抓取事实：

```json
{
  "url": "https://xxx.com/article",
  "final_url": "https://xxx.com/article",
  "fetched_at": "2026-08-11T15:31:02+09:00",

  "http_status": 200,
  "content_type": "text/html",
  "content_length": 182734,

  "fetch_method": "http",

  "raw_file": "raw.html"
}
```

如果 Playwright fallback：

```json
"fetch_method": "playwright"
```

你现有 Fetcher 本来就已经有 HTTP + Playwright fallback 设计。

---

# 十三、这里建议增加一个 `source_type`

因为你的来源不只有博客。

未来可能：

```text
X
微信
博客
GitHub
文档
论文
Newsletter
```

所以：

```json
"source_type": "blog"
```

可以定义：

```text
x
wechat
blog
github
documentation
paper
newsletter
other
```

这会非常有价值。

例如以后：

> “看看我收藏的 GitHub 源码分析。”

直接过滤。

---

# 十四、原始 Snapshot 与 Article 的关系

最终：

```text
article_id = 01K2ABCXYZ123
```

下面所有东西都是同一个 Article Asset：

```text
01K2ABCXYZ123/
│
├── article.md
│
├── metadata.json
│
└── snapshot/
    ├── raw.html
    └── meta.json
```

所以：

```text
article.md
    │
    │ same article_id
    ▼
metadata.json
    │
    │ snapshot.path
    ▼
snapshot/raw.html
```

而不是：

```text
article.md
   ↓
URL
   ↓
重新下载
```

这样作者删除文章后，你的本地资产依然完整。

---

# 十五、现有 Snapshot 目录怎么迁移？

删除

---

# 十六、我建议的 P0 Pipeline

最终：

```text
                    飞书 URL
                       │
                       ▼
                Go Gateway
                       │
                 URL normalize
                       │
                    Dedup
                       │
                       ▼
                 Kafka ingest
                       │
                       ▼
                  Fetcher
                       │
             ┌─────────┴─────────┐
             │                   │
             ▼                   ▼
        raw HTML             fetch meta
             │
             ▼
                  Extractor
             │
             ├──正文提取
             ├──质量检测
             ├──language
             └──content_hash
             │
             ▼
        Knowledge Generator
             │
             ├── summary
             ├── category
             ├── tags
             ├── concepts
             └── knowledge notes
             │
             ├───────────────────────┐
             ▼                       ▼
        article.md             metadata.json
             │
             └──────────────┐
                            │
                            ▼
                     Chunk / Embedding
                            │
                            ▼
                          Qdrant
```

这里有一个关键改变：

> **Article Generator 是 P0 的核心阶段；Embedding 是 P1 的下游索引阶段。**

---

# 十八、Extractor Service 的职责因此需要重新定义

当前：

```text
Extractor
=
HTML → Markdown → Chunk
```

P0 后：

```text
Extractor
=
HTML
 ↓
Canonical Markdown
 ↓
Knowledge Article
 ↓
Article Asset
 ↓
Chunk
```

代码目录可以从现在的：

```text
core/
├── extract.py
├── chunk.py
├── metadata.py
├── embedding.py
└── qdrant_store.py
```

扩展成：

```text
core/
├── fetch.py
├── extract.py
├── article.py          # AI知识整理
├── article_writer.py   # article.md / metadata.json
├── metadata.py
├── chunk.py
├── embedding.py
└── qdrant_store.py

storage/
├── raw_snapshot.py
└── article_store.py
```

你现在的设计本身已经预留了 `metadata.py` 和 `raw_snapshot.py`。

---

# 十九、数据库也应该稍微扩展

现有：

```text
url_state
chunk_registry
```

已经能够管理 Pipeline 和 Qdrant Chunk。

P0 建议在 `url_state` 增加：

```sql
article_id
article_path
ai_metadata_version
ai_generated_at
```

例如：

```sql
ALTER TABLE url_state
ADD COLUMN article_id TEXT,
ADD COLUMN article_path TEXT,
ADD COLUMN ai_metadata_version INT,
ADD COLUMN ai_generated_at TIMESTAMPTZ;
```

这样：

```text
URL
 ↓
url_state
 ↓
article_id
 ↓
data/library/articles/{article_id}/
```

关系就明确了。

---

# 二十、P0 的“成功”也需要重新定义

你现在的端到端验收标准是：

> Qdrant 里查到 chunk，并且 `url_state` 到终态。

这对 RAG Pipeline 是正确的。

但现在 P0 应该新增一个更重要的验收标准：

```text
飞书发送 URL
       ↓
最终产生
       ↓
articles/{article_id}/
    ├── article.md
    ├── metadata.json
    └── snapshot/
         ├── raw.html
         └── meta.json
```

并且：

### article.md

必须包含：

- 标题
- 作者/发布时间（能获取则获取）
- AI 摘要
- Category
- Tags
- Concepts
- AI 知识整理
- 原文全文
- 原文 URL

### metadata.json

必须可以独立描述 Article Asset。

### raw.html

必须能够在原站不可访问时提供历史内容。

### 数据库

必须能够：

```text
URL → Article Asset
```

进行定位。

---

# 二十一、最终 P0 的核心数据关系

我建议把这张图作为整个项目后续开发的核心：

```text
                 URL
                  │
                  │ 1:1
                  ▼
              URL State
                  │
                  │
                  ▼
           ┌──────────────┐
           │ Article Asset│
           └──────────────┘
                  │
        ┌─────────┼─────────┐
        │         │         │
        ▼         ▼         ▼
   article.md metadata  snapshot
        │                   │
        │                   ▼
        │               raw.html
        │
        ▼
     AI知识笔记
        +
     原文全文
```

而：

```text
Article Asset
      │
      ▼
  Chunk / Embedding
      │
      ▼
    Qdrant
      │
      ▼
     P1
 AI增强搜索
```

因此以后即使你把：

```text
Qdrant
```

换成：

```text
Elasticsearch
```

甚至：

```text
Postgres + pgvector
```

你的**个人技术图书馆资产完全不受影响**。

这是这个设计最重要的价值。

---

# 二十二、我建议 P0 V1 暂时不要做的东西

为了避免重新陷入“技术做得越来越复杂”，下面这些先不做：

- ❌ 多轮记忆
- ❌ Agent
- ❌ Conversation
- ❌ 自动生成学习路线
- ❌ 知识图谱
- ❌ 自动关联文章
- ❌ 收藏评分
- ❌ 用户手工编辑标签 UI
- ❌ 多级 Category
- ❌ 复杂 Web UI
- ❌ RAG Answer

甚至：

> **Qdrant 都不是 P0 的验收条件。**

只要 Article Asset 已经完整产生，P0 的核心目标就达成了。

---

# 二十三、我建议把 P0 拆成 5 个开发 Milestone

### M1 — Article Asset Storage

先实现：

```text
article_id
article.md
metadata.json
snapshot/
```

先不用 AI。

---

### M2 — Article Metadata Extraction

从现有网页正文提取：

```text
title
author
published_at
language
source_type
```

---

### M3 — AI Knowledge Generator

增加：

```text
summary
category
tags
concepts
knowledge_notes
```

使用 Structured Output。

---

### M4 — Markdown Writer

把 AI 输出 + 原文：

```text
article.md
```

完整生成。

---

### M5 — End-to-End

最终：

```text
飞书发 URL
    ↓
自动处理
    ↓
本地出现 Article Asset
    ↓
打开 article.md
    ↓
像阅读自己的技术学习笔记
```

**做到 M5，我会认为 P0 第一版真正完成。**
