# 个人知识库 RAG 在线阶段设计（意图识别 + Hybrid Retrieval + Rerank）

## 0. 技术栈补充说明

在线阶段复用离线阶段的基础设施，并新增两个组件：

| 组件 | 选型 | 说明 |
|---|---|---|
| 关系数据库 | PostgreSQL（复用） | 新增会话历史、查询日志、反馈表 |
| 向量检索 | Qdrant（复用） | 复用离线阶段写入的 `tech_blog_kb` collection |
| **关键词检索（新增）** | **Elasticsearch（BM25）** | 承接之前提到的"混合索引"方案，离线阶段的 Embedder Service 需要**同步双写**到 ES（见第 8 节） |
| 消息队列 | Kafka（复用） | 用于异步查询日志，避免阻塞在线响应链路 |
| LLM | Gemini（复用，`langchain-google-genai`） | 承担意图识别、Query 改写、最终答案生成 |
| **Rerank（新增）** | **本地交叉编码器（`bge-reranker-v2-m3`）** | 个人项目低 QPS，自托管比调用云端 Rerank API 更省成本，且支持中英混合 |
| API 服务框架 | FastAPI（新增） | 异步、原生支持 SSE 流式响应，与 httpx/LangChain 技术栈一致 |

**核心设计原则**：在线链路是**同步请求-响应**路径，工程重点是**延迟控制**（并发检索、流式生成）和**幂等可观测**（查询日志异步落盘不阻塞主链路）。

---

## 1. 整体流程图

```mermaid
flowchart TD
    U["用户输入<br/>query + session_id"] --> H1["加载会话历史<br/>PostgreSQL conversation_history"]
    H1 --> I["意图识别 + Query改写 + 过滤条件抽取<br/>Gemini 单次 structured output 调用"]

    I -->|"闲聊/超出知识库范围"| G0["直接生成回复<br/>Gemini，不检索"]
    I -->|"需要检索"| PAR["并发混合检索"]

    subgraph PAR["并发混合检索 asyncio.gather"]
        direction LR
        RV["向量检索 Qdrant<br/>query embedding via Gemini"]
        RK["关键词检索 Elasticsearch<br/>BM25"]
    end

    PAR --> F["结果融合<br/>RRF Reciprocal Rank Fusion"]
    F --> RR["Rerank<br/>bge-reranker-v2-m3 交叉编码器"]
    RR --> CB["上下文组装<br/>token预算截断 + 同URL相邻chunk合并"]
    CB --> G["答案生成<br/>Gemini 流式，system prompt + 历史 + context"]

    G --> CITE["引用信息映射<br/>chunk metadata → url/title"]
    G0 --> RESP["SSE 流式返回前端"]
    CITE --> RESP

    RESP --> LOGK["异步produce<br/>Kafka rag.query.log"]
    LOGK --> LOGC["日志消费者<br/>写入 PostgreSQL query_log"]
    RESP --> FE["前端展示 + 反馈按钮"]
    FE -->|"👍/👎"| FB[("PostgreSQL feedback")]
```

---

## 2. 意图识别 + Query 改写（单次 LLM 调用合并）

个人知识库场景 QPS 低，但对**延迟敏感**（交互式问答）。为了减少一次往返，把"意图分类""指代消解/Query 改写""过滤条件抽取"合并成**一次 Gemini structured output 调用**，而不是拆成 3 次 LLM 调用。

### 2.1 意图分类体系

| intent | 说明 | 后续动作 |
|---|---|---|
| `retrieval_qa` | 需要检索知识库回答的技术问题 | 进入 hybrid retrieval |
| `chitchat` | 打招呼/闲聊 | 直接 Gemini 生成，不检索 |
| `clarification_needed` | 问题过于模糊（如"这个怎么用"但无上文指代对象） | 直接反问用户，不检索 |
| `out_of_scope` | 与技术博客知识库明显无关的问题 | 提示超出知识库范围，仍可选择是否用 Gemini 通用知识回答（可配置） |

### 2.2 结构化输出 Schema

```python
from pydantic import BaseModel, Field
from typing import Literal, Optional

class QueryAnalysis(BaseModel):
    intent: Literal["retrieval_qa", "chitchat", "clarification_needed", "out_of_scope"]
    rewritten_query: str = Field(description="结合对话历史，消解指代后的独立完整问题；若无需改写则原样返回")
    filters: Optional[dict] = Field(
        default=None,
        description="从问题中抽取的检索过滤条件，如 {'published_after': '2024-01-01', 'lang': 'zh'}"
    )
    clarification_prompt: Optional[str] = Field(
        default=None, description="仅当 intent=clarification_needed 时填写，向用户提出的反问"
    )
```

```python
from langchain_google_genai import ChatGoogleGenerativeAI

llm = ChatGoogleGenerativeAI(model="gemini-2.5-flash", temperature=0)  # 用较小/较快模型做意图识别，控制延迟
structured_llm = llm.with_structured_output(QueryAnalysis)

analysis: QueryAnalysis = structured_llm.invoke(
    build_intent_prompt(query=query, history=conversation_history)
)
```

> 意图识别环节建议用 **Gemini Flash 系列**（轻量、低延迟模型），生成答案环节再用效果更好的 Pro 系列模型，具体模型名以 Google 官方文档当前可用列表为准。

### 2.3 Prompt 设计要点

- 明确告知模型知识库范围是"技术博客内容"，判断 `out_of_scope` 时以此为界。
- `rewritten_query` 的改写只做**指代消解**（把"它""这个方案"替换为历史中的具体实体），不做语义扩写，避免引入检索噪声。
- `filters` 抽取要限定在**已知 payload 字段范围内**（`published_time`、`lang`、`url` 域名等），Prompt 中列出可用字段，防止模型编造检索系统不支持的字段。

---

## 3. Hybrid Retrieval（向量 + BM25 并发检索）

### 3.1 向量检索（Qdrant）

```python
query_vector = embeddings_model.embed_query(analysis.rewritten_query)  # task_type="RETRIEVAL_QUERY"

vector_hits = qdrant_client.query_points(
    collection_name="tech_blog_kb",
    query=query_vector,
    query_filter=build_qdrant_filter(analysis.filters),  # 复用 payload index
    limit=20,
)
```

> 注意：查询侧 Embedding 调用需指定 `task_type="RETRIEVAL_QUERY"`（区别于离线阶段写入时用的 `RETRIEVAL_DOCUMENT"），Gemini Embedding 模型针对不同 task_type 有专门优化，两者不一致会明显降低检索效果。

### 3.2 关键词检索（Elasticsearch BM25）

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

### 3.3 并发执行

```python
vector_hits, keyword_hits = await asyncio.gather(
    vector_search(analysis.rewritten_query, analysis.filters),
    keyword_search(analysis.rewritten_query, analysis.filters),
)
```

### 3.4 结果融合：RRF（Reciprocal Rank Fusion）

向量分数（cosine）和 BM25 分数量纲不同，**不做加权求和**，而是用排名倒数融合，业界验证效果稳定且无需调超参：

```python
def reciprocal_rank_fusion(result_lists: list[list[str]], k: int = 60) -> dict[str, float]:
    """result_lists: 每个检索器返回的 point_id 有序列表（按相关性降序）"""
    scores: dict[str, float] = {}
    for result_list in result_lists:
        for rank, point_id in enumerate(result_list, start=1):
            scores[point_id] = scores.get(point_id, 0.0) + 1.0 / (k + rank)
    return scores

fused_scores = reciprocal_rank_fusion(
    [[h.id for h in vector_hits], [h["_id"] for h in keyword_hits]]
)
candidate_ids = sorted(fused_scores, key=fused_scores.get, reverse=True)[:30]  # 取融合后 top30 送入 rerank
```

融合后按 `candidate_ids` 从 Qdrant/ES 结果中取出对应的 chunk 全文 + metadata（两路结果去重合并，同一 `point_id` 只保留一份）。

---

## 4. Rerank（交叉编码器精排）

RRF 融合结果仍是"粗排"，用交叉编码器对 query 和每个候选 chunk **联合编码**打分，精度显著高于双塔向量相似度：

```python
from FlagEmbedding import FlagReranker

reranker = FlagReranker("BAAI/bge-reranker-v2-m3", use_fp16=True)  # 进程启动时加载一次，常驻内存

pairs = [(analysis.rewritten_query, chunk["text"]) for chunk in candidates]
rerank_scores = reranker.compute_score(pairs, normalize=True)

reranked = sorted(zip(candidates, rerank_scores), key=lambda x: x[1], reverse=True)
top_chunks = [c for c, score in reranked if score >= RERANK_THRESHOLD][:TOP_N]  # 建议 TOP_N=5~8
```

- `bge-reranker-v2-m3` 支持中英混合，与技术博客中英夹杂的场景匹配。
- `RERANK_THRESHOLD` 建议设置一个绝对阈值（如 0.3，需结合实际数据调参），低于阈值的候选即使排名靠前也不纳入上下文，避免"矮子里拔将军"式的强行拼凑上下文导致幻觉。
- 若阈值过滤后无一命中，直接进入"知识库中未找到相关内容"的兜底回复路径，不勉强生成。

---

## 5. 上下文组装（Context Building）

- **Token 预算控制**：用 Gemini 的 `count_tokens` 或近似 tokenizer 累加 `top_chunks` 的 token 数，超过预算（如 4000 token）时按 rerank 分数截断。
- **同源相邻 chunk 合并**：若 `top_chunks` 中出现同一 `url` 且 `chunk_index` 相邻的多个 chunk，合并为一段连续文本，避免上下文断裂重复计入。
- **来源标注**：每个 chunk 拼入 Prompt 时带上编号和来源标题，便于生成阶段做引用映射：

```
[1] 来源:《深入理解 CNI 插件原理》(https://example.com/post/123)
CNI（Container Network Interface）……

[2] 来源:《K8s 网络排障实录》(https://example.com/post/456)
……
```

---

## 6. 答案生成与引用

```python
gen_llm = ChatGoogleGenerativeAI(model="gemini-2.5-pro", temperature=0.3, streaming=True)

system_prompt = """你是用户个人技术知识库的问答助手。
只依据下方提供的资料回答问题，资料标注了编号 [1][2]...
回答时在对应内容后用 [编号] 标注引用来源；若资料不足以回答，明确告知用户知识库中未找到相关内容，不要编造。
"""

async for chunk in gen_llm.astream(build_messages(system_prompt, conversation_history, context, query)):
    yield chunk.content  # 通过 FastAPI StreamingResponse / SSE 逐 token 推给前端
```

生成结束后，将回答中出现的 `[n]` 引用编号映射回 `top_chunks` 的 `url`/`title`，作为结构化 `citations` 字段随 SSE 的最后一个事件一并返回前端展示。

---

## 7. API 契约（FastAPI）

```
POST /api/query
Request:
{
  "session_id": "uuid",
  "query": "用户问题"
}

Response: text/event-stream
event: status      data: {"stage": "analyzing_intent"}
event: status      data: {"stage": "retrieving"}
event: status      data: {"stage": "generating"}
event: answer      data: {"delta": "增量文本token"}
event: citations   data: {"citations": [{"index":1,"url":"...","title":"..."}]}
event: done        data: {}
```

```
POST /api/feedback
{
  "query_log_id": "uuid",
  "rating": "up" | "down",
  "comment": "可选"
}
```

`status` 事件用于前端展示"正在检索…"这类中间态，提升低延迟场景之外的可感知体验。

---

## 8. PostgreSQL 表设计（在线阶段新增）

```sql
-- 会话历史（多轮对话上下文，用于指代消解）
CREATE TABLE conversation_history (
    id              BIGSERIAL PRIMARY KEY,
    session_id      UUID NOT NULL,
    role            TEXT NOT NULL,  -- user / assistant
    content         TEXT NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX idx_conv_history_session ON conversation_history(session_id, created_at);

-- 查询日志（异步写入，用于分析和后续调优）
CREATE TABLE query_log (
    id                  UUID PRIMARY KEY,
    session_id          UUID NOT NULL,
    raw_query           TEXT NOT NULL,
    rewritten_query      TEXT,
    intent               TEXT,
    retrieved_point_ids  JSONB,     -- RRF融合后送入rerank的候选
    reranked_point_ids   JSONB,     -- 最终进入上下文的chunk
    answer               TEXT,
    latency_ms           INT,
    created_at            TIMESTAMPTZ DEFAULT now()
);

-- 用户反馈
CREATE TABLE feedback (
    id              BIGSERIAL PRIMARY KEY,
    query_log_id    UUID REFERENCES query_log(id),
    rating          TEXT NOT NULL,  -- up / down
    comment         TEXT,
    created_at      TIMESTAMPTZ DEFAULT now()
);
```

- `query_log` 由 Kafka `rag.query.log` 消费者异步写入，主响应链路只需 `produce`（fire-and-forget，不等待写库），避免拖慢用户可感知延迟。
- `retrieved_point_ids` / `reranked_point_ids` 落库便于后续离线分析"召回了但没被 rerank 选中"的 case，用于调 `RERANK_THRESHOLD` 或排查提取/分块质量问题。

---

## 9. 对离线阶段的联动改动（Elasticsearch 双写）

引入 Elasticsearch 后，离线阶段的 **Embedder Service** 需要在 Qdrant upsert 成功后，**同步双写**到 Elasticsearch，两边用同一个 `point_id` 作为文档 `_id`，保证增量更新/删除时两个索引始终一致：

```python
es_client.index(
    index="tech_blog_kb",
    id=str(point_id),          # 与 Qdrant point_id 一致
    document={
        "url": chunk["metadata"]["url"],
        "title": chunk["metadata"]["title"],
        "section_path": chunk["metadata"]["section_path"],
        "text": chunk["text"],
        "lang": chunk["metadata"]["lang"],
        "published_time": chunk["metadata"]["published_time"],
    },
)
```

- 清理旧版本 chunk 时（离线阶段第6节的 stale_ids 逻辑），同步对 Elasticsearch 执行 `delete(index=..., id=stale_id)`。
- 建议把这一步操作封装为统一的 `DualIndexWriter`（内部先写 Qdrant 再写 ES，任一失败都记录到 `processing_failures` 并整体判定该 URL 处理失败，避免两个索引不一致）。

---

## 10. 缓存与性能

- 个人项目 QPS 低，**不引入 Redis**，用一张轻量 `query_cache` 表（`query_hash` 主键，命中直接复用上次结果，TTL 通过 `created_at` + 应用层判断过期）即可满足偶发重复提问的加速需求，保持技术栈精简。
- 意图识别用 Gemini Flash（低延迟），生成用 Gemini Pro（质量优先），两级模型搭配平衡响应速度与效果。
- Rerank 模型常驻进程内存加载（避免每次请求重新加载模型权重），FastAPI 用 `lifespan` 钩子在服务启动时初始化一次。

---

## 11. 代码目录结构

```
rag_online/
├── config.py                     # PG_DSN, QDRANT_PATH, ES_HOST, GEMINI_API_KEY, KAFKA_BOOTSTRAP
├── api/
│   ├── main.py                    # FastAPI app + lifespan（加载reranker/embedding client等常驻资源）
│   ├── routers/
│   │   ├── query.py                 # POST /api/query，SSE流式
│   │   └── feedback.py               # POST /api/feedback
│   └── schemas.py                     # 请求/响应 Pydantic 模型
├── intent/
│   ├── schema.py                       # QueryAnalysis
│   ├── prompt.py                        # 意图识别 prompt 模板
│   └── classifier.py                     # 调用 Gemini structured output
├── retrieval/
│   ├── vector_search.py                   # Qdrant 查询
│   ├── keyword_search.py                   # Elasticsearch 查询
│   ├── fusion.py                            # RRF 实现
│   ├── rerank.py                             # bge-reranker 封装（进程内单例）
│   └── context_builder.py                     # token预算截断 + 相邻chunk合并
├── generation/
│   ├── prompt.py                                # system prompt 模板
│   ├── generator.py                              # Gemini流式生成
│   └── citation.py                                # 引用编号 → chunk metadata 映射
├── db/
│   ├── schema_online.sql                           # 第8节建表语句
│   ├── conversation_repo.py
│   ├── query_log_repo.py
│   └── feedback_repo.py
├── kafka_io/
│   └── query_log_producer.py                          # fire-and-forget 异步日志produce
├── logging_consumer/
│   └── query_log_consumer.py                            # 消费 rag.query.log 写入 PostgreSQL
└── tests/
    ├── test_fusion.py
    ├── test_context_builder.py
    └── test_intent_classifier.py
```

---

## 12. 代码交付计划（分阶段，供 Coding Agent 执行）

| 阶段 | 交付内容 | 可独立验收标准 |
|---|---|---|
| **M1：检索核心** | `retrieval/` 全部模块（向量检索、ES检索、RRF融合、rerank封装） | 给定固定 query，能返回融合+精排后的 chunk 列表；`fusion.py`/`context_builder.py` 附单元测试，不依赖真实 Gemini/网络 |
| **M2：意图识别** | `intent/` 模块 | 给定 (query, history) 样例集，验证 intent 分类准确率和 rewritten_query 的指代消解效果 |
| **M3：生成与引用** | `generation/` 模块 | 给定固定 context，验证流式生成可用、引用编号正确映射回 metadata |
| **M4：API 服务** | `api/` 模块，串联 M1-M3 | `POST /api/query` 端到端可跑通，SSE 事件序列符合第7节契约 |
| **M5：离线联动 + 日志闭环** | 离线阶段 `DualIndexWriter`（第9节）、`kafka_io/`、`logging_consumer/`、`db/` | 手动触发一次离线处理后，ES 与 Qdrant 数据一致；发起一次在线查询后，`query_log` 表有对应记录 |

> 建议 M1 优先交付且独立可测（不依赖 API 服务和数据库落库），因为检索质量是整条链路效果的核心，值得先用固定测试集反复调 `RERANK_THRESHOLD`、`TOP_N`、RRF 的 `k` 参数，再往上搭生成和服务层。

---

## 13. 与个人知识库场景匹配的取舍说明

- Elasticsearch 相比 Qdrant 自带的稀疏检索能力（如有）更成熟稳定，且是"混合索引"场景的业界标准组合，值得为此新增一个组件；个人项目单机 ES（无需集群）即可。
- Rerank 选择自托管交叉编码器而非调用云端 API：个人知识库查询频率低、数据不涉及需要极致精度的商业场景，自托管模型消除了额外的 API 成本和网络延迟，且可离线运行。
- 未引入向量数据库层面的"混合检索"能力（如 Qdrant 的稀疏向量），而是用独立的 Elasticsearch，是为了让关键词检索始终保持纯正的 BM25 效果，避免和向量索引强耦合，后续替换任一方都更灵活。
