-- kb-capture 初始 schema —— 依据 contracts/database/database_schema.md 生成
-- (golang-migrate 格式)

-- ===================== articles 文章请求主表 =====================
CREATE TABLE IF NOT EXISTS articles (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    url                 VARCHAR(2048) NOT NULL,
    raw_url             VARCHAR(2048) NOT NULL,
    user_id             VARCHAR(64)   NOT NULL,
    status              VARCHAR(32)   NOT NULL DEFAULT 'pending',
    error_message       TEXT,
    retry_count         INTEGER       NOT NULL DEFAULT 0,
    snapshot_path       TEXT,
    article_path        TEXT,
    ai_metadata_version INTEGER       NOT NULL DEFAULT 1,
    ai_generated_at     TIMESTAMPTZ,
    processed_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_articles_status CHECK (
        status IN ('pending','fetching','extracted','processing','completed','invalid','failed')
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_url      ON articles (url);
CREATE INDEX IF NOT EXISTS        idx_user_id ON articles (user_id);
CREATE INDEX IF NOT EXISTS        idx_status  ON articles (status);

-- ===================== url_seen URL 去重表 (Go 网关侧) =====================
CREATE TABLE IF NOT EXISTS url_seen (
    url              TEXT PRIMARY KEY,
    first_seen_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_enqueued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    seen_count       INTEGER     NOT NULL DEFAULT 1
);

-- ===================== outbox_events 事务发件箱表 (Go 网关侧) =====================
CREATE TABLE IF NOT EXISTS outbox_events (
    id          BIGSERIAL PRIMARY KEY,
    topic       TEXT        NOT NULL,
    message_key TEXT        NOT NULL,
    payload     JSONB       NOT NULL,
    status      VARCHAR(32) NOT NULL DEFAULT 'pending',
    retry_count INTEGER     NOT NULL DEFAULT 0,
    last_error  TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at     TIMESTAMPTZ,
    CONSTRAINT chk_outbox_status CHECK (status IN ('pending','sent','failed'))
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox_events (id) WHERE status = 'pending';

-- ===================== article_processing_logs 处理流程日志表 =====================
CREATE TABLE IF NOT EXISTS article_processing_logs (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    article_id    UUID        NOT NULL REFERENCES articles (id),
    stage         VARCHAR(32) NOT NULL,
    status        VARCHAR(32) NOT NULL,
    input_data    JSONB,
    output_data   JSONB,
    error_message TEXT,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at  TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_log_article_id ON article_processing_logs (article_id);
CREATE INDEX IF NOT EXISTS idx_log_stage      ON article_processing_logs (stage);

-- ===================== article_assets 知识资产表 =====================
CREATE TABLE IF NOT EXISTS article_assets (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    article_id   UUID         NOT NULL UNIQUE REFERENCES articles (id),
    title        VARCHAR(512),
    author       VARCHAR(128),
    published_at DATE,
    saved_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    original_url VARCHAR(2048),
    summary      TEXT,
    category     VARCHAR(64),
    core_points  JSONB,
    note_content TEXT,
    full_text    TEXT,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_assets_category   ON article_assets (category);
CREATE INDEX IF NOT EXISTS idx_assets_created_at ON article_assets (created_at);

-- ===================== article_tags 标签表 =====================
CREATE TABLE IF NOT EXISTS article_tags (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    asset_id   UUID        NOT NULL REFERENCES article_assets (id),
    name       VARCHAR(64) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_asset_name UNIQUE (asset_id, name)
);

CREATE INDEX IF NOT EXISTS idx_tags_asset_id ON article_tags (asset_id);
CREATE INDEX IF NOT EXISTS idx_tags_name     ON article_tags (name);

-- ===================== article_categories 分类表 =====================
CREATE TABLE IF NOT EXISTS article_categories (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        VARCHAR(64)  NOT NULL UNIQUE,
    description VARCHAR(255),
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ===================== updated_at 自动维护触发器 =====================
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_articles_updated    ON articles;
CREATE TRIGGER trg_articles_updated
    BEFORE UPDATE ON articles
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

DROP TRIGGER IF EXISTS trg_assets_updated      ON article_assets;
CREATE TRIGGER trg_assets_updated
    BEFORE UPDATE ON article_assets
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

DROP TRIGGER IF EXISTS trg_categories_updated  ON article_categories;
CREATE TRIGGER trg_categories_updated
    BEFORE UPDATE ON article_categories
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
