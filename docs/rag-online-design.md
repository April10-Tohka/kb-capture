# RAG 在线阶段（Query / Inference）设计与实现

**项目名称**：个人知识库增强型 RAG  
**技术栈**：LangChain + Google Embedding (`gemini-embedding-001`) + Qdrant（Hybrid: dense+sparse）+ Cross-encoder 重排 + 意图 Router  
**设计目标**：让 LLM 结合用户个人收藏的推文/博客素材与自身知识储备，提供带引用、口吻可调的高质量中文回答。  
**更新日期**：2026-07-23（本期：在线阶段 LangChain 模块化重写落地）

---

## 0. 本期范围与决策（2026-07-22 收敛）

在线阶段（飞书 @机器人 问答）重构，经逐枝确认 6 项决策：

| #   | 维度       | 决策                                               | 说明                                                                                           |
| --- | ---------- | -------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| 1   | 框架       | **LangChain**                                      | 重写 `retrieve.py` + `worker_rag.py`，在线检索/生成模块化                                      |
| 2   | 检索       | **Hybrid(dense+sparse) + Cross-encoder Rerank**    | reranker=`BAAI/bge-reranker-v2-m3`                                                             |
| 3   | Query 理解 | **只上意图 Router（A/B/C）**，不上 Query Expansion | Router 切换人设 + 候选窗口，零额外索引轮次                                                     |
| 4   | 输出       | **纯文本答案 + 结构化引用**                        | payload 不变，Router 人设塑造行文，飞书渲染零改动                                              |
| 5   | 生产基建   | **不做**                                           | 无 cache / 可观测 / guardrails（沿用现有兜底）                                                 |
| 6   | 异步契约   | **严格最小**                                       | `intent` 不出 Python；`feishu.rag.results` 维持 `{rag_question_id, answer, citations, status}` |

**离线阶段（数据清洗 / 抓取 / `b_generate.py` / `f_rag.py`）本期不动**；其 LangChain 兼容问题（import 崩溃）留待离线重构时处理。

### 与原设计文档的偏差

- **去掉 Query Expansion**：每问少一次 LLM 往返，Hybrid+Rerank 已补回召回。
- **去掉结构化输出（answer/key_insights/...）**：飞书群是聊天场景，纯文本+行内引用更自然；结构化会撞 2000 字截断且需改 Go 渲染。
- **检索改为真 Hybrid + 重排**：原文档只提"可结合 BM25"，现落地 dense+sparse(RRF) + bge-reranker-v2-m3。

---

## 1. 整体流程图（实际实现）

```mermaid
flowchart TD
    A[1. 用户输入 Query] --> R{2. 意图 Router<br>分类 A/B/C}
    R -->|A 理论深潜| S1[人设: 资深评审 / 候选窗口30]
    R -->|B 工程实操| S2[人设: 技术合伙人 / 候选窗口20]
    R -->|C 概念综述| S3[人设: 知识梳理者 / 候选窗口15]

    S1 --> C[3. 查询向量化]
    S2 --> C
    S3 --> C

    C --> D[4. Hybrid 检索 Qdrant<br>dense⊕sparse RRF 融合]
    D --> E[5. Cross-encoder 重排<br>bge-reranker-v2-m3 → top_k]
    E --> F[6. 上下文组装 + 引用编号]
    F --> G[7. 动态 Prompt 构建<br>Router 人设 + 通用规则]
    G --> H[8. LLM 生成<br>ChatGoogleGenerativeAI]
    H --> I["9. 返回 {answer, citations}"]
```

> Query Expansion 节点已从原设计删除（决策 3）。

---

## 2. 模块化文件结构（python/rag/online/）

| 模块                         | 职责                                                                                                         |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `config.py`                  | 集合名、稠密/稀疏向量名、重排模型、稀疏模型、默认 top_k                                                      |
| `embeddings.py`              | 稠密（复用 `rag.embed`，RETRIEVAL_QUERY）+ 稀疏（fastembed splade）                                          |
| `vectorstore.py`             | Qdrant 客户端、`ensure_sparse_config`（幂等补稀疏配置）、`hybrid_search`（RRF 融合，稀疏缺失自动退化纯稠密） |
| `citations.py`               | `format_context`（编号文本）+ `build_citations`（引用列表，顺序与编号严格对应）                              |
| `prompts.py`                 | 通用规则 + A/B/C 三套人设 + Router 分类提示                                                                  |
| `router.py`                  | `IntentRouter`：LLM 结构化分类 A/B/C → 人设 + 候选窗口（失败回退 B）                                         |
| `generator.py`               | 答案生成：优先 `ChatGoogleGenerativeAI`，缺失/失败回退 `google.genai`                                        |
| `vectorize.py`               | 查询向量化（单一职责）：`vectorize_query(text)` → `QueryVectors(dense, sparse)`，稀疏失败降级仅稠密         |
| `hybrid_retriever.py`        | Hybrid 检索（单一职责）：`hybrid_retrieve(vectors, window)` → 融合候选 Document（重排前）                    |
| `reranker.py`                | Cross-encoder 重排（单一职责）：`Reranker.rerank(query, docs, top_k)` + `doc_to_hit` 转换边界                |
| `pipeline.py`                | `RAGPipeline`：显式串联 router→vectorize→hybrid_retriever→reranker→citations→generator，产出 `{answer, citations}` |
| `../retrieve.py`             | 门面：`ask(query, top_k)` 委托 `RAGPipeline.run`（签名/返回结构兼容 `worker_rag`）                           |
| `../worker/worker_rag.py`    | Kafka 消费者：调 `ask` → 发 `feishu.rag.results`（重试逻辑不变）                                             |
| `scripts/backfill_sparse.py` | 一次性：给 `kb_notes` 补 sparse 向量，解锁 Hybrid（仅动 Qdrant）                                             |

---

## 3. 关键设计点

### 3.1 Hybrid 检索与稀疏向量的来源

- 稠密：`gemini-embedding-001`（1536 维，COSINE），查询用 `RETRIEVAL_QUERY` 与入库对齐。
- 稀疏：`fastembed` 的 `SparseTextEmbedding`（splade），补精确词召回（库名/报错串/API 名）。
- 融合：RRF（k=60）合并两路排序，缓解分数尺度不一致。
- **约束**：现有 `kb_notes` 只有稠密向量，`sparse` 配置与向量由 `scripts/backfill_sparse.py` 一次性补加；**未跑 backfill 前 Hybrid 自动退化为纯稠密**，上线即可用。

### 3.2 重排

- `FlagEmbeddingReranker(model="BAAI/bge-reranker-v2-m3", top_n=top_k)`（LangChain community）。
- 候选窗口（重排前池子）按意图：A=30 / B=20 / C=15；最终 `top_k=5`（与飞书引用前 5 一致）。

### 3.3 意图 Router

- LLM 结构化分类（A/B/C），映射人设与候选窗口；失败回退 B。
- 分类结果仅内部使用，不进飞书 payload（决策 6）。

### 3.4 引用编号一致性（重要）

- `citations.py` 的 `format_context` 与 `build_citations` 对同一 `hits` 列表操作，`[1][2]…` 编号顺序 == citations 列表下标。
- Go 端 `renderRAGAnswer` 按 citations 下标渲染 `[i] 《title》 url`，两者必须严格对应，重排后不得打乱。

### 3.5 降级链

- 检索空 → 友好文案。
- 生成失败 → 降级返回"检索到但无法总结" + 片段。
- worker `ask` 异常 → 重投 `feishu.rag`（attempts+1，上限 3）→ 发 `failed` 让 Go 兜底。

---

## 4. 依赖新增（requirements.txt）

```
langchain>=0.3
langchain-community>=0.3
langchain-google-genai>=2.0
flagembedding>=1.3        # 拉 torch（约 GB 级）
fastembed>=0.6            # 拉 onnxruntime
```

> 首次运行会下载 `bge-reranker-v2-m3`（~600MB）与 splade 模型。

## 5. 上线步骤（用户在 WSL 执行）

1. `cd ~/kb-capture/python && pip install -r requirements.txt`
2. `python scripts/backfill_sparse.py` # 解锁 Hybrid（仅动 Qdrant）
3. 重启 `start_python.sh`（含 RAG worker）
4. 飞书群 @机器人 验证链路
