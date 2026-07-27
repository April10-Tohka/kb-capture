-- rag_pipeline 初始化迁移 (见 docs/rag_offline_pipeline_qdrant.md §3)
-- 放入 rag schema, 与 Go 侧 gateway schema 隔离(见 docs/feishu_rag_gateway_design.md §0)。
CREATE SCHEMA IF NOT EXISTS rag;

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

-- chunk 级注册表: 记录每个 URL 当前在 Qdrant 中的所有 point_id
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
