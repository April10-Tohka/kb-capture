"""RAG 离线阶段（数据入库 / 索引构建）模块化代码。

链路：数据抽取 ETL → 文本清洗与标准化 → 智能分块 Chunking →
元数据增强 Metadata Enrichment → 向量化 Embedding → 存入向量数据库。

各节点拆为单一职责模块，由 pipeline.py 显式编排；
与在线阶段 python/rag/online/ 对称，便于维护、高内聚低耦合。
"""
