# RAG 项目在线阶段（Query / Inference）生产级流程设计

**项目名称**：个人知识库增强型 RAG  
**技术栈**：LangChain + Google Embedding (`gemini-embedding-001`) + Qdrant + Markdown 素材  
**设计目标**：让 LLM 结合用户个人收藏的推文/博客素材与自身强大知识储备，提供结构化、实用、带引用的高质量回答。  
**更新日期**：2026-07-22

## 个人知识库的核心定位

它的核心价值不在于“提供真理”，而在于“建立连接与触发思考”。

推文决定了你的技术视野（知道有这么个东西），而大模型决定了你理解这个技术的深度与准确度（懂它的底层原理并能落地）。在使用时，让大模型充当你的技术合伙人，你们一起拿着这篇推文，评估它、拆解它、吸收它，这才是个人 RAG 系统的终极形态。

## 1. 整体流程图

```mermaid
flowchart TD
    A[1. 用户输入 Query] --> B[2. Preprocessing & Query Expansion]
    B --> R{2.5 Query Router <br>意图分类}

    R -->|分类 A: 理论/八股文| S1[设定权重: LLM主导]
    R -->|分类 B: 工程/架构| S2[设定权重: 素材主导]
    R -->|分类 C: 纯总结| S3[设定权重: 仅限素材]

    S1 --> C[3. Query Embedding]
    S2 --> C
    S3 --> C

    C --> D[4. Hybrid Retrieval Qdrant]
    D --> E[5. Reranking]
    E --> F[6. Context Assembly]

    F --> G[7. 动态 Prompt 构建 <br>根据Router分支加载不同模板]
    G --> H[8. LLM 生成]
    H --> I[9. 返回结果]
```

## 2. 详细生产级流程步骤

### 2.1 Query 接收与预处理（Preprocessing）

- 接收用户原始问题
- 执行输入清洗、长度检查
- **Query Expansion**：生成 2-3 个语义改写版本（提升召回）
- 关键词提取与问题意图初步识别
- **LangChain 实现**：`RunnableLambda` 或 LLM-based Query Rewriter
- **生产要求**：超时控制、详细日志记录

### 2.2 Query Embedding

- 调用 `GoogleGenerativeAIEmbeddings(model="gemini-embedding-001")`
- 对原始 Query 及扩展版本进行批量 Embedding
- **生产优化**：重试机制、异步支持

### 2.3 检索（Hybrid Retrieval）

- **向量数据库**：Qdrant
- 主要采用向量相似度搜索
- 支持 Metadata 过滤（来源、日期、作者、标签等）
- 可结合 BM25 / Sparse Vector 实现混合检索
- 初步召回 Top 40~60 条记录
- **LangChain 组件**：`QdrantVectorStore` + `EnsembleRetriever`

### 2.4 重排序（Reranking）

- 使用 Cross-Encoder 模型（如 `bge-reranker-large`）
- 从初步结果中精选 Top 8~15 条最相关素材
- **LangChain**：`ContextualCompressionRetriever` 或独立 Reranker 链

### 2.5 上下文组装 + Citation Tracking

- 保留每个 chunk 的完整元数据（`source`、`url`、`date`、`author` 等）
- 如果遇到相似度极高但观点不同的 Chunk，优先保留 date（收藏时间）最新的素材
- 按相关性排序、去重、控制总长度
- 生成带编号的上下文文本，便于后续引用

### 2.6 Prompt 构建

- 构造结构化 System Prompt
- 核心要求：LLM 必须融合个人素材中的洞见 + 自身知识进行系统化回答
- 核心约束：你不仅是知识的总结者，更是资深技术评审。请评估提供的参考素材，如果素材中有过时的工程实践或不严谨的推断，请结合你自身的知识储备予以指正，并提供更优的现代解决方案
- 明确指定输出结构和引用格式

### 2.7 LLM 生成（Structured Output）

- 使用 Pydantic + `with_structured_output` 实现严格结构化输出
- **推荐输出 Schema**：
  - `answer`：详细回答
  - `key_insights`：关键洞见列表
  - `practical_steps`：实用步骤/建议
  - `references`：引用素材列表（含编号、来源、关键点）

### 2.8 后处理与最终输出

- 解析 LLM 返回的结构化数据
- 渲染为美观的 Markdown 格式
- 添加来源引用（支持超链接）
- 附加生成说明与免责声明
- 保存本次查询日志（用于后续迭代优化）

## 3. 生产级保障措施

- **Caching**：相同/相似 Query 的检索与生成结果缓存（推荐 Redis）
- **Logging & Observability**：集成 LangSmith 或自建监控系统（记录检索分数、Token 消耗、响应时间等）
- **Error Handling**：
  - Embedding / Qdrant 失败 → 降级为纯 LLM 回答
  - LLM 输出格式异常 → 自动重试 + 解析 fallback
- **Rate Limiting & Cost Control**：对 Google API 进行限流
- **Guardrails**：输出安全检查、长度控制
- **监控指标**：平均响应时间、召回质量、用户反馈

## 4. 输出示例结构（供参考）

```markdown
### 回答

**核心回答**  
...

**关键洞见**

- ...

**实用设计步骤**

1. ...

**参考个人素材**

1. [X推文 @xxx - 2025.XX]：关键观点...
```
