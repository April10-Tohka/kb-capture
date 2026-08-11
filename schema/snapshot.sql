-- kb-capture 数据库完整结构快照(schema-only, 不含数据)
--
-- 用途: 让人一眼看清当前项目有哪些表/字段/索引, 不必翻 migrate 文件。
-- 生成方式: 由 scripts/update_snapshot.sh 在 migrate 之后用 pg_dump 导出, 覆盖本文件:
--     bash scripts/update_snapshot.sh
-- 当前内容: 与 deploy/migrations/0001_init.up.sql 应用后的结构一致(手工对齐基线)。
-- 仅含本项目在用的两个 schema: gateway(Go 网关) + rag(Python RAG 管道)。
-- 旧 public 表(tasks/notes/chunks/outbox/rag_questions/processed_commands)已废弃删除, 不在此快照中。


-- ===================== gateway schema (Go 网关: 飞书接入 + outbox/relay) =====================

CREATE SCHEMA gateway;

-- 去重判定表: 归一化 URL 最近一次成功入队时间(冷却窗口去重, 见 feishu_rag_gateway_design.md §2.3)
CREATE TABLE gateway.url_seen (
    url                 TEXT PRIMARY KEY,
    first_seen_at       TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    last_enqueued_at    TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    seen_count          INTEGER NOT NULL DEFAULT 1
);

-- Outbox 表: Go 本地事务写入, relay 后台轮询投递 Kafka
CREATE TABLE gateway.outbox_events (
    id              BIGSERIAL PRIMARY KEY,
    topic           TEXT NOT NULL,
    message_key     TEXT NOT NULL,
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending',
    retry_count     INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    sent_at         TIMESTAMP WITH TIME ZONE
);
CREATE INDEX idx_outbox_pending ON gateway.outbox_events (id) WHERE (status = 'pending');


-- ===================== rag schema (Python RAG 离线管道) =====================

CREATE SCHEMA rag;

-- URL 处理状态主表
CREATE TABLE rag.url_state (
    url                 TEXT PRIMARY KEY,
    content_hash        TEXT,
    status              TEXT NOT NULL DEFAULT 'pending',
    title               TEXT,
    published_time      TIMESTAMP WITH TIME ZONE,
    lang                TEXT,
    raw_html_path       TEXT,
    chunk_count         INTEGER DEFAULT 0,
    last_crawl_time     TIMESTAMP WITH TIME ZONE,
    last_checked_time   TIMESTAMP WITH TIME ZONE,
    error_message       TEXT,
    created_at          TIMESTAMP WITH TIME ZONE DEFAULT now(),
    updated_at          TIMESTAMP WITH TIME ZONE DEFAULT now(),
    author              TEXT,
    article_id          TEXT,
    article_path        TEXT,
    ai_metadata_version INTEGER,
    ai_generated_at     TIMESTAMP WITH TIME ZONE
);
CREATE UNIQUE INDEX uq_url_state_article_id ON rag.url_state (article_id) WHERE (article_id IS NOT NULL);

-- chunk 级注册表: 每个 URL 当前在 Qdrant 中的所有 point_id
CREATE TABLE rag.chunk_registry (
    point_id        UUID PRIMARY KEY,
    url             TEXT NOT NULL REFERENCES rag.url_state(url) ON DELETE CASCADE,
    chunk_index     INTEGER NOT NULL,
    section_path    TEXT,
    token_count     INTEGER,
    created_at      TIMESTAMP WITH TIME ZONE DEFAULT now(),
    UNIQUE (url, chunk_index)
);
CREATE INDEX idx_chunk_registry_url ON rag.chunk_registry (url);

-- 失败日志表(覆盖所有阶段)
CREATE TABLE rag.processing_failures (
    id              BIGSERIAL PRIMARY KEY,
    url             TEXT,
    stage           TEXT,
    error_type      TEXT,
    error_message   TEXT,
    kafka_topic     TEXT,
    kafka_offset    BIGINT,
    retry_count     INTEGER DEFAULT 0,
    created_at      TIMESTAMP WITH TIME ZONE DEFAULT now()
);
CREATE INDEX idx_processing_failures_url ON rag.processing_failures (url);

-- 查询日志(在线阶段, 由 logging_consumer 消费 rag.query.log 异步写入)
CREATE TABLE rag.query_log (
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
    latency_ms           INTEGER,
    created_at           TIMESTAMP WITH TIME ZONE DEFAULT now()
);
CREATE INDEX idx_query_log_created ON rag.query_log (created_at);
CREATE INDEX idx_query_log_intent ON rag.query_log (intent);

-- updated_at 自动维护触发器(url_state)
CREATE FUNCTION rag.set_updated_at() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN NEW.updated_at = now(); RETURN NEW; END;
$$;
CREATE TRIGGER trg_url_state_updated BEFORE UPDATE ON rag.url_state
    FOR EACH ROW EXECUTE FUNCTION rag.set_updated_at();
