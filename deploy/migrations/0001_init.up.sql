-- kb-capture 初始化迁移(合并旧 0009 gateway schema + 0010 rag schema 为单一基线)
-- 见 docs/feishu_rag_gateway_design.md §2.3 与 docs/rag_offline_pipeline_qdrant.md §3
-- 旧 public 表(tasks/notes/chunks/outbox/rag_questions/processed_commands)已废弃, 不在本迁移内。
-- 完整结构快照见 schema/snapshot.sql(由 scripts/update_snapshot.sh 在 migrate 后用 pg_dump 生成)。
CREATE SCHEMA IF NOT EXISTS gateway;
CREATE SCHEMA IF NOT EXISTS rag;

-- ===================== gateway schema (Go 网关: 飞书接入 + outbox/relay) =====================
-- 去重判定表: 归一化 URL 最近一次成功入队时间(冷却窗口去重)
CREATE TABLE IF NOT EXISTS gateway.url_seen (
    url                 TEXT PRIMARY KEY,
    first_seen_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_enqueued_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    seen_count          INT NOT NULL DEFAULT 1
);

-- Outbox 表: Go 本地事务写入, relay 后台轮询投递 Kafka
CREATE TABLE IF NOT EXISTS gateway.outbox_events (
    id              BIGSERIAL PRIMARY KEY,
    topic           TEXT NOT NULL,                          -- 目前固定 'rag.url.ingest'
    message_key     TEXT NOT NULL,                          -- 归一化 url, 作为 kafka key
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending',        -- pending / sent / failed
    retry_count     INT NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at         TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_outbox_pending ON gateway.outbox_events (id) WHERE status = 'pending';

-- ===================== rag schema (Python RAG 离线管道) =====================
-- URL 处理状态主表
CREATE TABLE IF NOT EXISTS rag.url_state (
    url                 TEXT PRIMARY KEY,
    content_hash        TEXT,
    status              TEXT NOT NULL DEFAULT 'pending',
    -- pending / fetching / extracting / embedding / success
    -- / fetch_failed / extract_failed / embed_failed / low_quality / deleted
    title               TEXT,
    published_time      TIMESTAMPTZ,
    lang                TEXT,
    raw_html_path       TEXT,
    chunk_count         INT DEFAULT 0,
    last_crawl_time     TIMESTAMPTZ,      -- 最近一次实际重新处理(hash变化)的时间
    last_checked_time   TIMESTAMPTZ,      -- 最近一次检查(含hash命中跳过)的时间
    error_message       TEXT,
    created_at          TIMESTAMPTZ DEFAULT now(),
    updated_at          TIMESTAMPTZ DEFAULT now()
);

-- chunk 级注册表: 每个 URL 当前在 Qdrant 中的所有 point_id
CREATE TABLE IF NOT EXISTS rag.chunk_registry (
    point_id        UUID PRIMARY KEY,
    url             TEXT NOT NULL REFERENCES rag.url_state(url) ON DELETE CASCADE,
    chunk_index     INT NOT NULL,
    section_path    TEXT,
    token_count     INT,
    created_at      TIMESTAMPTZ DEFAULT now(),
    UNIQUE (url, chunk_index)
);
CREATE INDEX IF NOT EXISTS idx_chunk_registry_url ON rag.chunk_registry(url);

-- 失败日志表(覆盖所有阶段)
CREATE TABLE IF NOT EXISTS rag.processing_failures (
    id              BIGSERIAL PRIMARY KEY,
    url             TEXT,
    stage           TEXT,      -- fetch / extract / chunk / embed / upsert
    error_type      TEXT,
    error_message   TEXT,
    kafka_topic     TEXT,
    kafka_offset    BIGINT,
    retry_count     INT DEFAULT 0,
    created_at      TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_processing_failures_url ON rag.processing_failures(url);

-- updated_at 自动维护触发器(url_state)
CREATE OR REPLACE FUNCTION rag.set_updated_at() RETURNS TRIGGER AS $$
BEGIN NEW.updated_at = now(); RETURN NEW; END;
$$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS trg_url_state_updated ON rag.url_state;
CREATE TRIGGER trg_url_state_updated BEFORE UPDATE ON rag.url_state
    FOR EACH ROW EXECUTE FUNCTION rag.set_updated_at();
