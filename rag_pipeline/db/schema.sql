-- rag_pipeline 数据库 schema (见 docs/rag_offline_pipeline_qdrant.md §3)
-- 与 deploy/migrations/0010_rag_schema.up.sql 内容一致; 此处为 rag_pipeline 自带的可直接
-- psql 执行版本(deploy/ 那份供现有 migrate 容器自动应用)。两者修改需同步。
CREATE SCHEMA IF NOT EXISTS rag;

CREATE TABLE IF NOT EXISTS rag.url_state (
    url                 TEXT PRIMARY KEY,
    content_hash        TEXT,
    status              TEXT NOT NULL DEFAULT 'pending',
    title               TEXT,
    published_time      TIMESTAMPTZ,
    lang                TEXT,
    raw_html_path       TEXT,
    chunk_count         INT DEFAULT 0,
    last_crawl_time     TIMESTAMPTZ,
    last_checked_time   TIMESTAMPTZ,
    error_message       TEXT,
    created_at          TIMESTAMPTZ DEFAULT now(),
    updated_at          TIMESTAMPTZ DEFAULT now()
);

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

CREATE TABLE IF NOT EXISTS rag.processing_failures (
    id              BIGSERIAL PRIMARY KEY,
    url             TEXT,
    stage           TEXT,
    error_type      TEXT,
    error_message   TEXT,
    kafka_topic     TEXT,
    kafka_offset    BIGINT,
    retry_count     INT DEFAULT 0,
    created_at      TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_processing_failures_url ON rag.processing_failures(url);

CREATE OR REPLACE FUNCTION rag.set_updated_at() RETURNS TRIGGER AS $$
BEGIN NEW.updated_at = now(); RETURN NEW; END;
$$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS trg_url_state_updated ON rag.url_state;
CREATE TRIGGER trg_url_state_updated BEFORE UPDATE ON rag.url_state
    FOR EACH ROW EXECUTE FUNCTION rag.set_updated_at();
