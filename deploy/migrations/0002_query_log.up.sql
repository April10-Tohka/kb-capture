-- rag.query_log: 在线阶段查询日志(见 docs/rag_online_pipeline.md §9)
-- 放 rag schema(与离线表同 schema 不同表, 物理隔离); 由 logging_consumer 消费 rag.query.log 异步写入。
CREATE TABLE IF NOT EXISTS rag.query_log (
    id                   UUID PRIMARY KEY,
    message_id           TEXT,
    chat_id              TEXT,
    raw_query            TEXT NOT NULL,
    rewritten_query      TEXT,
    intent               TEXT,
    retrieved_point_ids  JSONB,
    reranked_point_ids   JSONB,
    answer               TEXT,
    status               TEXT,
    latency_ms           INT,
    created_at           TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_query_log_created ON rag.query_log(created_at);
CREATE INDEX IF NOT EXISTS idx_query_log_intent ON rag.query_log(intent);
