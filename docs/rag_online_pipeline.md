# 个人知识库 RAG 在线阶段设计（飞书 @机器人 → Kafka → Hybrid 检索 + Rerank + 生成）

> 本文档承接 `rag_offline_pipeline_qdrant.md`（RAG 离线阶段，Python 侧，已实现）。
> 离线阶段把抓取→分块→Embedding→Qdrant 的产物落库到 collection `tech_blog_kb`（768 维 COSINE，
> payload 含 url/title/section_path/published_time/lang/content_hash/chunk_index/chunk_count/source_type/text，
> point_id = uuid5(NAMESPACE, f"{url}#{chunk_index}")），并向 Kafka `rag.url.completed` 产出完成事件。
>
> **在线阶段只读 Qdrant collection，不写、不改离线代码**。入口是飞书群 @机器人提问，由 Go 网关
> 收事件、发占位消息、produce 问题到 Kafka，Python 消费执行 RAG 全流程后 produce 答案，Go 消费后
> edit 占位消息为最终答案。**Go 与 Python 仅经 Kafka 解耦**。

---

## 0. 技术栈与前提

| 组件 | 选型 | 说明 |
|---|---|---|
| 入口 | 飞书群 @机器人（im.message.receive_v1） | Go 网关 WS 长连接接收，与"丢链接"链路共用同一飞书客户端 |
| 消息队列 | Kafka（复用） | 新增 `rag.query.request`（Go→Python）、`rag.query.response`（Python→Go）、`rag.query.log`（异步日志）；复用离线的 `rag.url.completed` 做 ES 增量同步 |
| 向量检索 | Qdrant（复用，只读） | 复用离线写入的 `tech_blog_kb`；查询侧 Embedding 用 `task_type=RETRIEVAL_QUERY` |
| **关键词检索（新增）** | **Elasticsearch（BM25）** | 与 Qdrant 同名 index `tech_blog_kb`，文档 `_id` = Qdrant point_id；**索引由在线侧自己维护（§8），不改离线代码** |
| Rerank | 本地交叉编码器 `bge-reranker-v2-m3`（`FlagEmbedding`） | 进程常驻内存加载一次；中英混合适配技术博客场景 |
| LLM | Gemini（`langchain-google-genai`） | 意图识别用 Flash（低延迟），答案生成用 Pro（质量） |
| 关系数据库 | PostgreSQL（复用） | 仅新增一张 `rag.query_log`（Kafka 异步写） |

### 两阶段代码独立的边界（重要）

"两阶段独立"指 **代码包物理隔离、不互相 import**：`rag_online/` 与 `rag_pipeline/` 是并列的两个 Python 包，各自的 `config.py` / `kafka_io/` / `db/` / **embedding 客户端** / **Qdrant 客户端** 全部自成一套、各自按需自定义实现，不因"复用"而互相掣肘修改。

共享的只是**数据层**，不共享代码：

| 共享层 | 离线 | 在线 |
|---|---|---|
| Qdrant collection `tech_blog_kb` | 写入（Embedder） | 只读（向量检索） |
| PG 实例 | `rag.url_state` / `chunk_registry` / `processing_failures` | `rag.query_log`（不同表，物理隔离） |
| Kafka 集群 | 产 `rag.url.completed` 等离线 topic | 产/消费 `rag.query.*`；**消费 `rag.url.completed` 做 ES 增量同步** |

> 在线消费离线的 `rag.url.completed` 是"数据事件订阅"，不是代码依赖——在线侧自己实现消费逻辑与 ES 写入，离线代码完全不动。

### 核心设计原则

1. **非流式、一问一答**：飞书消息 edit 不支持高频流式增量；Python 同步执行全流程，一次性 produce 完整答案。Go 侧"思考中…占位消息 → edit 为答案"两态，链路最简（1 进 1 出业务消息）。
2. **单轮问答**：本期不维护会话历史。群聊 @机器人 本质是离散提问，意图识别不做跨轮指代消解，`rewritten_query` 只做轻量规范化。
3. **无 FastAPI / 无 HTTP API**：在线是 Kafka 消费循环，不是请求-响应服务。
4. **query_log 走 Kafka 异步**：主链路 fire-and-forget produce `rag.query.log`，独立 consumer 写库，不阻塞响应。

---

## 1. 整体流程图

```mermaid
flowchart TD
    U["飞书群 @机器人提问"] --> GO1["Go 网关: 收事件 + 解析问题文本"]
    GO1 --> GO2["Go: 发'思考中…'占位消息\n记下占位 message_id"]
    GO2 --> REQ[("Kafka: rag.query.request\nkey=message_id")]

    REQ --> PY1["Python rag_online: 消费 request"]
    PY1 --> I["意图识别 + Query规范化\nGemini Flash structured output"]
    I -->|"chitchat/out_of_scope/clarification"| GEN0["直接生成(不检索)"]
    I -->|"retrieval_qa"| PAR["并发混合检索 asyncio.gather"]

    subgraph PAR["并发混合检索"]
        direction LR
        RV["向量检索 Qdrant\ntask_type=RETRIEVAL_QUERY"]
        RK["关键词检索 Elasticsearch\nBM25"]
    end

    PAR --> F["结果融合 RRF"]
    F --> RR["Rerank\nbge-reranker-v2-m3"]
    RR --> CB["上下文组装\ntoken预算 + 同源相邻合并 + 编号"]
    CB --> GEN["答案生成\nGemini Pro(非流式)"]
    GEN0 --> CITE
    GEN --> CITE["引用映射\n[n] → url/title"]

    CITE --> LOGK[("Kafka: rag.query.log\nfire-and-forget")]
    CITE --> RESP[("Kafka: rag.query.response\nkey=message_id")]

    RESP --> GO3["Go 网关: 消费 response"]
    GO3 --> GO4["Go: edit 占位消息为最终答案\n(含[n]引用 + 来源链接)"]

    LOGK --> LOGC["logging_consumer\n写入 rag.query_log"]

    subgraph ESSYNC["ES 索引同步(在线侧独立维护)"]
        DONE[("消费 rag.url.completed")] --> SYNC["从 Qdrant 按 url 拉 chunk\nbulk index ES + 删 stale"]
    end
```

---

## 2. Kafka 消息契约

> 契约同步到 `contracts/kafka_topics.md`（开发时更新）。业务消息以 `message_id` 为 key，保证同一问答落同分区、有序。

### 2.1 `rag.query.request`（Go 网关 → Python rag_online）

Go 收到 @机器人提问后：先在群里发"正在思考…"占位消息，拿到占位 `message_id`，再 produce 本消息。

```jsonc
// key = 占位 message_id
{
  "message_id": "om_xxx",        // Go 发的占位消息 id; Python 原样回传, Go 据此 edit
  "chat_id": "oc_xxx",           // 群 id(溯源用)
  "question": "用户问题文本",     // Go 已去除 @机器人 占位符 + 首尾空白
  "ask_time": "2026-07-28T10:00:00Z"
}
```

### 2.2 `rag.query.response`（Python rag_online → Go 网关）

```jsonc
// key = message_id(与 request 一致)
{
  "message_id": "om_xxx",
  "status": "answered",          // answered / no_result / error
  "answer": "答案文本(含 [n] 引用)",
  "citations": [                 // status=answered 才有
    {"index": 1, "url": "...", "title": "..."}
  ],
  "intent": "retrieval_qa",
  "latency_ms": 3200
}
```

### 2.3 `rag.query.log`（Python rag_online → logging_consumer，fire-and-forget）

主链路生成答案后立即 produce，不等写库；独立 consumer 消费后写 `rag.query_log`。

```jsonc
// key = message_id
{
  "id": "uuid",                  // query_log 主键
  "message_id": "om_xxx",
  "chat_id": "oc_xxx",
  "raw_query": "...",
  "rewritten_query": "...",
  "intent": "retrieval_qa",
  "retrieved_point_ids": ["uuid", "..."],   // RRF 融合后送入 rerank 的候选
  "reranked_point_ids": ["uuid", "..."],    // 最终进入上下文的 chunk
  "answer": "...",
  "status": "answered",
  "latency_ms": 3200
}
```

### 2.4 Go 侧 I/O 职责（不在本文档展开实现，仅约定契约）

- 收 `im.message.receive_v1`，判断 @本机器人 → 提取 question 文本（去 @_user_N 占位符）
- 发占位消息"正在思考…"（飞书 create message API）→ 得 `message_id`
- produce `rag.query.request`（key=message_id）
- 消费 `rag.query.response` → 按 `status` edit 占位消息：
  - `answered`：替换为 `answer` + 末尾来源链接列表（由 `citations` 渲染）
  - `no_result`：替换为兜底话术
  - `error`：替换为"问答服务暂时异常"提示

---

## 3. 意图识别与 Query 规范化（单次 LLM 调用）

**单轮设定**：本期不维护会话历史，意图识别输入只有当前 `question`，不做跨轮指代消解。`rewritten_query` 退化为"轻量规范化"（去残留占位符、合并空白、必要时补全为完整问句）。

### 3.1 意图分类体系

| intent | 说明 | 后续动作 |
|---|---|---|
| `retrieval_qa` | 需要检索知识库回答的技术问题 | 进入 hybrid retrieval → rerank → 生成 |
| `chitchat` | 打招呼/闲聊 | 直接 Gemini 生成，不检索 |
| `clarification_needed` | 问题过于模糊（如"这个怎么用"且无上下文） | 直接反问，不检索 |
| `out_of_scope` | 与技术博客知识库明显无关 | 提示超出范围（可配置是否仍用通用知识答） |

### 3.2 结构化输出 Schema

```python
from pydantic import BaseModel, Field
from typing import Literal, Optional

class QueryAnalysis(BaseModel):
    intent: Literal["retrieval_qa", "chitchat", "clarification_needed", "out_of_scope"]
    rewritten_query: str = Field(
        description="规范化后的完整问题; 单轮场景下通常≈原问题, 仅清理占位符/空白"
    )
    filters: Optional[dict] = Field(
        default=None,
        description="从问题抽取的检索过滤条件, 如 {'lang': 'zh'}; 限定在 payload 已知字段"
    )
    clarification_prompt: Optional[str] = Field(
        default=None, description="仅 intent=clarification_needed 时填, 向用户的反问"
    )
```

### 3.3 调用与 Prompt 要点

```python
from langchain_google_genai import ChatGoogleGenerativeAI

intent_llm = ChatGoogleGenerativeAI(model="gemini-2.5-flash", temperature=0)
structured = intent_llm.with_structured_output(QueryAnalysis)
analysis: QueryAnalysis = structured.invoke(build_intent_prompt(question))
```

- Prompt 明确告知知识库范围是"技术博客内容"，以此为 `out_of_scope` 判定边界。
- `filters` 抽取限定在 payload 已知字段（`lang`、`published_time`、`url` 域名），Prompt 列出可用字段防止模型编造。
- 意图识别用 Flash（低延迟），生成用 Pro（质量），两级模型搭配。

> **未来多轮演进（本期不做）**：若需多轮，基于飞书 `thread_id`/`root_id` 在线临时拉取同话题历史消息拼入 Prompt，**不在 DB 持久化会话历史**——既支持多轮又避免引入 `conversation_history` 表的维护负担。

---

## 4. Hybrid Retrieval（向量 + BM25 并发检索 + RRF 融合）

### 4.1 向量检索（Qdrant，只读）

```python
query_vector = embeddings_model.embed_query(analysis.rewritten_query)  # task_type="RETRIEVAL_QUERY"

vector_hits = qdrant_client.query_points(
    collection_name="tech_blog_kb",
    query=query_vector,
    query_filter=build_qdrant_filter(analysis.filters),  # 复用离线建的 payload index(url/lang/published_time)
    limit=20,
)
```

> 查询侧 Embedding 必须指定 `task_type="RETRIEVAL_QUERY"`（离线写入用 `RETRIEVAL_DOCUMENT"`），两者不一致会明显降低召回。在线侧的 embedding 客户端独立实现（不复用离线 `rag_pipeline/core/embedding.py`）。

### 4.2 关键词检索（Elasticsearch BM25）

```python
es_query = {
    "query": {
        "bool": {
            "must": [{"match": {"text": analysis.rewritten_query}}],
            "filter": build_es_filter(analysis.filters),
        }
    },
    "size": 20,
}
keyword_hits = es_client.search(index="tech_blog_kb", body=es_query)
```

ES index `tech_blog_kb` 的文档结构见 §8（由在线侧自己同步写入）。

### 4.3 并发执行

```python
vector_hits, keyword_hits = await asyncio.gather(
    vector_search(analysis.rewritten_query, analysis.filters),
    keyword_search(analysis.rewritten_query, analysis.filters),
)
```

### 4.4 结果融合：RRF（Reciprocal Rank Fusion）

向量分数（cosine）和 BM25 分数量纲不同，**不做加权求和**，用排名倒数融合，业界验证效果稳定且无需调超参：

```python
def reciprocal_rank_fusion(result_lists: list[list[str]], k: int = 60) -> dict[str, float]:
    """result_lists: 每个检索器返回的 point_id 有序列表(按相关性降序)"""
    scores: dict[str, float] = {}
    for result_list in result_lists:
        for rank, point_id in enumerate(result_list, start=1):
            scores[point_id] = scores.get(point_id, 0.0) + 1.0 / (k + rank)
    return scores

fused_scores = reciprocal_rank_fusion(
    [[h.id for h in vector_hits], [h["_id"] for h in keyword_hits]]
)
candidate_ids = sorted(fused_scores, key=fused_scores.get, reverse=True)[:30]  # top30 送 rerank
```

融合后按 `candidate_ids` 从 Qdrant/ES 结果取对应 chunk 全文 + metadata（两路去重合并，同一 `point_id` 只保留一份）。

---

## 5. Rerank（交叉编码器精排）

RRF 融合仍是"粗排"，用交叉编码器对 (query, chunk) 联合编码打分，精度显著高于双塔相似度：

```python
from FlagEmbedding import FlagReranker

# 进程启动时加载一次, 常驻内存(避免每请求重载权重)
reranker = FlagReranker("BAAI/bge-reranker-v2-m3", use_fp16=True)

pairs = [(analysis.rewritten_query, chunk["text"]) for chunk in candidates]
rerank_scores = reranker.compute_score(pairs, normalize=True)

reranked = sorted(zip(candidates, rerank_scores), key=lambda x: x[1], reverse=True)
top_chunks = [c for c, s in reranked if s >= RERANK_THRESHOLD][:TOP_N]  # 建议 TOP_N=5~8
```

- `bge-reranker-v2-m3` 支持中英混合，适配技术博客场景。
- `RERANK_THRESHOLD`（绝对阈值，如 0.3，需结合数据调）过滤"矮子里拔将军"的强行拼凑，降低幻觉。
- **阈值过滤后无一命中** → 走 `no_result` 兜底路径（response `status=no_result`），不勉强生成。

---

## 6. 上下文组装（Context Building）

- **Token 预算**：用 Gemini `count_tokens` 或近似 tokenizer 累加 `top_chunks` token 数，超预算（如 4000）按 rerank 分数截断。
- **同源相邻合并**：若 `top_chunks` 出现同 `url` 且 `chunk_index` 相邻的多个 chunk，合并为连续文本，避免上下文断裂/重复。
- **来源编号标注**：每个 chunk 拼入 Prompt 时带编号和来源标题，供生成阶段引用映射：

```
[1] 来源:《深入理解 CNI 插件原理》(https://example.com/post/123)
CNI（Container Network Interface）……

[2] 来源:《K8s 网络排障实录》(https://example.com/post/456)
……
```

---

## 7. 答案生成与引用（非流式）

**非流式**：飞书 edit 是整条替换、有频率限制，不适合高频流式增量。Python 同步生成完整答案后一次性 produce `rag.query.response`；Go 收到后 edit 占位消息。用户等待期看"正在思考…"，答案就绪后整条替换。

```python
gen_llm = ChatGoogleGenerativeAI(model="gemini-2.5-pro", temperature=0.3)  # 非 streaming

system_prompt = """你是用户个人技术知识库的问答助手。
只依据下方资料回答, 资料标注了编号 [1][2]...
回答时在对应内容后用 [编号] 标注引用来源; 若资料不足以回答, 明确告知知识库中未找到, 不要编造。
"""

answer_text = gen_llm.invoke(build_messages(system_prompt, context, question)).content
citations = map_citations(answer_text, top_chunks)  # [n] → {index, url, title}
```

- `map_citations`：正则 `\[([0-9]+)\]` 提取出现的编号，去重排序，映射回 `top_chunks` 的 `url`/`title`。
- 兜底分支：`chitchat`/`out_of_scope`/`clarification_needed` 直接 Gemini 生成（无 context、无 citations）；`no_result` 用固定兜底话术。

---

## 8. Elasticsearch 索引同步（在线侧独立维护，不改离线）

ES 是在线阶段独有的组件，**索引由在线侧自己构建与维护**，离线 Embedder 完全不动。数据源是 Qdrant（已含 chunk 全文 + metadata）。

### 8.1 ES index 文档结构

```
index: tech_blog_kb   (与 Qdrant collection 同名, 便于对应)
_id:   <point_id>     (与 Qdrant point_id 一致, 保证增量 upsert/删除一致)
fields:
  url             keyword
  title           text (keyword multi-field, 用于过滤/聚合)
  section_path    text
  text            text (BM25 主检索字段)
  lang            keyword
  published_time  date
```

### 8.2 增量同步：消费 `rag.url.completed`

在线侧一个独立 consumer 订阅离线产出的 `rag.url.completed`（key=url，value 含 `{url, chunk_count, content_hash, completed_time}`）：

```python
# 收到 completed 事件后:
# 1) 从 Qdrant 按 url filter 拉该 url 当前所有 chunk(point_id + payload.text + metadata)
current_points = qdrant.scroll(filter={"url": url}, with_payload=True)
# 2) bulk index 到 ES(_id = point_id)
es_client.bulk(index="tech_blog_kb", actions=[{"_id": p.id, "_source": to_es_doc(p)} for p in current_points])
# 3) 删 ES 里该 url 但不在 current_points 中的 stale 文档(离线删 stale Qdrant point 后, ES 同步删)
es_ids = [p.id for p in current_points]
existing = es_client.search(index="tech_blog_kb", query={"term": {"url": url}}, size=200)
stale = [h["_id"] for h in existing["hits"]["hits"] if h["_id"] not in es_ids]
if stale:
    es_client.bulk(index="tech_blog_kb", actions=[{"_op_type":"delete","_id": s} for s in stale])
```

- 这一步**只动 ES，不碰 Qdrant/离线代码**。在线侧自己算 url 维度的 diff 保证 ES 与 Qdrant 一致。
- 任一步失败 → 记日志重试（消费 offset 不提交直到成功，at-least-once；ES upsert 幂等）。

### 8.3 全量同步脚本

首次启用或 ES 重建时跑：`scripts/sync_es_full.py`（在线包内）scroll Qdrant 全量 → bulk index ES。手动触发，不在主链路。

---

## 9. PostgreSQL 表设计（仅一张，Kafka 异步写）

```sql
-- 查询日志: 由 logging_consumer 消费 rag.query.log 异步写入
-- 放 rag schema(与离线表同 schema 不同表, 物理隔离); 在线代码独立, 不 import rag_pipeline
CREATE TABLE IF NOT EXISTS rag.query_log (
    id                   UUID PRIMARY KEY,
    message_id           TEXT,                 -- 飞书占位消息 id(溯源)
    chat_id              TEXT,                 -- 群 id(溯源)
    raw_query            TEXT NOT NULL,
    rewritten_query      TEXT,
    intent               TEXT,
    retrieved_point_ids  JSONB,                -- RRF 融合后送入 rerank 的候选
    reranked_point_ids   JSONB,                -- 最终进入上下文的 chunk
    answer               TEXT,
    status               TEXT,                 -- answered / no_result / error
    latency_ms           INT,
    created_at           TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX idx_query_log_created ON rag.query_log(created_at);
CREATE INDEX idx_query_log_intent ON rag.query_log(intent);
```

- 主链路 produce `rag.query.log`（fire-and-forget，不等写库），避免拖慢用户可感知延迟。
- `retrieved_point_ids` / `reranked_point_ids` 落库便于离线分析"召回了但没被 rerank 选中"的 case，调 `RERANK_THRESHOLD` / `TOP_N` / RRF `k`。

迁移文件：`deploy/migrations/0002_query_log.{up,down}.sql`（开发阶段交付，沿用 golang-migrate 格式）。

---

## 10. 代码目录结构

```
rag_online/                # 与 rag_pipeline/ 并列; 独立包, 不 import rag_pipeline
├── config.py              # PG_DSN, KAFKA_BOOTSTRAP, GEMINI_API_KEY, ES_HOST, QDRANT_*, RERANK_*, TOP_N
├── consumer.py            # 消费 rag.query.request, 编排全流程, produce rag.query.response + rag.query.log
├── intent/
│   ├── schema.py          # QueryAnalysis(pydantic)
│   ├── prompt.py          # 意图识别 prompt 模板
│   └── classifier.py      # Gemini structured output 调用
├── retrieval/
│   ├── vector_search.py   # Qdrant 查询(独立实现的 qdrant 客户端, task_type=RETRIEVAL_QUERY)
│   ├── keyword_search.py  # Elasticsearch BM25 查询
│   ├── fusion.py          # RRF 融合
│   ├── rerank.py          # bge-reranker 封装(进程内单例, 启动加载)
│   └── context_builder.py # token 预算截断 + 同源相邻合并 + 编号标注
├── generation/
│   ├── prompt.py          # system prompt 模板
│   ├── generator.py       # Gemini Pro 非流式生成
│   └── citation.py        # [n] → {url,title} 映射
├── index_sync/            # ES 索引同步(在线侧独有, 不改离线)
│   ├── es_client.py       # Elasticsearch 客户端封装
│   ├── incremental.py     # 消费 rag.url.completed → 按 url 拉 Qdrant → bulk index ES + 删 stale
│   └── full_sync.py       # 全量同步脚本(手动跑, scroll Qdrant → bulk index ES)
├── db/
│   └── query_log_repo.py  # rag.query_log 写入(psycopg3 同步)
├── kafka_io/
│   ├── topics.py          # RAG_QUERY_REQUEST / RAG_QUERY_RESPONSE / RAG_QUERY_LOG 常量
│   ├── producer.py        # kafka-python 封装(独立实现, 不复用离线)
│   └── consumer_base.py   # 手动 commit + 异常兜底(独立实现)
├── qdrant_client.py       # Qdrant 只读客户端(服务/本地双模, 独立实现, 不复用离线 qdrant_store)
├── embeddings.py          # Gemini query embedding(task_type=RETRIEVAL_QUERY, 独立实现)
├── logging_consumer.py    # 消费 rag.query.log → 写 rag.query_log
└── tests/
    ├── test_fusion.py
    ├── test_context_builder.py
    ├── test_citation.py
    └── test_intent_schema.py
```

**独立性说明**：`config.py` / `kafka_io/` / `db/` / `qdrant_client.py` / `embeddings.py` 全部在 `rag_online/` 内自成一套，**不 import `rag_pipeline.*`**。embedding 与 Qdrant 客户端各自按在线场景定制（查询侧 `task_type`、只读模式等），不因复用而与离线互相掣肘。

启动方式（`scripts/start_python.sh` 届时扩展，起 3 个进程）：
- `python -m rag_online.consumer`（消费 `rag.query.request`，主问答链路）
- `python -m rag_online.logging_consumer`（消费 `rag.query.log`，写库）
- `python -m rag_online.index_sync.incremental`（消费 `rag.url.completed`，同步 ES）

---

## 11. 代码交付计划（分阶段，方案确认后执行）

| 阶段 | 交付内容 | 可独立验收标准 |
|---|---|---|
| **M1：检索+精排核心** | `retrieval/`（vector_search、keyword_search、fusion、rerank、context_builder）+ `qdrant_client.py` + `embeddings.py` + `index_sync/es_client.py` | 给定固定 query + 预置 ES/Qdrant 数据，返回 RRF 融合 + rerank 后的 chunk 列表；`fusion.py`/`context_builder.py` 附单测（不依赖真实 Gemini/网络） |
| **M2：意图识别** | `intent/` 全部模块 | 给定固定 question 样例集，验证 intent 分类与 structured output 解析；`schema.py` 附单测 |
| **M3：生成与引用** | `generation/` 全部模块 | 给定固定 context，验证非流式生成可用、`[n]` 正确映射回 metadata；`citation.py` 附单测 |
| **M4：ES 索引同步** | `index_sync/incremental.py` + `index_sync/full_sync.py` | 手动跑全量同步后 ES 文档数 = Qdrant point 数；produce 一条 `rag.url.completed` 后 ES 对应 url 文档更新且 stale 被删 |
| **M5：消费编排 + 日志闭环** | `consumer.py` + `kafka_io/` + `db/` + `logging_consumer.py` + `config.py` + 迁移 `0002_query_log` | 手动 produce `rag.query.request`，消费后 `rag.query.response` 能被读到、`rag.query_log` 有记录（经 `rag.query.log` 异步落库） |
| **M6：端到端联调** | Go 网关 @机器人链路对接（Go 侧改动属 feishu-gateway，契约见 §2）+ `scripts/start_python.sh` 扩展 | 飞书群 @机器人提问 → 占位消息 → 数秒后 edit 为带引用的答案；`query_log` 有完整记录 |

> M1 优先交付且独立可测（不依赖 Kafka/DB），因 hybrid 检索 + rerank 质量是整条链路效果核心，值得先用固定测试集反复调 `RERANK_THRESHOLD`、`TOP_N`、RRF `k`、向量/关键词 `limit`，再往上搭意图/生成/编排层。

---

## 12. 取舍说明

- **引入 Elasticsearch（BM25）**：技术博客中英夹杂、含大量专有名词/代码标识符，纯向量检索对精确关键词匹配偏弱；BM25 补足关键词召回，hybrid + rerank 显著优于单路。ES 单机即可（无需集群），运维成本可接受。
- **ES 索引由在线侧维护，不改离线**：原方案要求离线 Embedder 双写 ES，违背"两阶段代码独立"。改为在线侧消费 `rag.url.completed` 事件，从 Qdrant 拉 chunk 自己写 ES + 算 stale diff。离线代码完全不动，ES 是在线独有职责。
- **两阶段代码独立**：`rag_online/` 与 `rag_pipeline/` 物理隔离，各自实现 embedding/Qdrant/kafka_io/db 客户端，不互相 import。共享仅限数据层（Qdrant collection、PG 实例、Kafka 集群）。这样 embedding/Qdrant 等公共依赖可各自按场景定制（离线写 `RETRIEVAL_DOCUMENT`、在线查 `RETRIEVAL_QUERY`），不因复用而互相掣肘。
- **单轮问答、不持久化会话历史**：群聊 @机器人本质离散提问，`conversation_history` 表维护收益低于成本。未来多轮用飞书 thread_id 临时拉历史拼 Prompt，不落 DB。
- **非流式生成**：飞书 edit 形态决定。牺牲"逐 token 打字"体验，换链路最简（1 进 1 出业务消息）与可靠性。用户等待期有"思考中"占位。
- **query_log 走 Kafka 异步**：主链路 fire-and-forget produce，独立 consumer 写库，不阻塞响应；即便写库慢/失败也不影响用户拿到答案。
- **Rerank 自托管而非云端 API**：个人项目查询频率低、数据无需极致精度商业场景，自托管 `bge-reranker-v2-m3` 消除额外 API 成本与网络延迟，可离线运行。代价是首次加载模型权重（GB 级 torch 依赖），进程常驻内存加载一次摊销。
- **去 `feedback` 表 / FastAPI**：个人项目反馈闭环与 HTTP API 暂不做，入口就是飞书群。
