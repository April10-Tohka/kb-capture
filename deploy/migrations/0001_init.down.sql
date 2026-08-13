-- kb-capture 初始 schema 回滚 —— 与 0001_init.up.sql 对应
-- (golang-migrate 格式)

DROP TRIGGER IF EXISTS trg_categories_updated ON article_categories;
DROP TRIGGER IF EXISTS trg_assets_updated     ON article_assets;
DROP TRIGGER IF EXISTS trg_articles_updated   ON articles;
DROP FUNCTION IF EXISTS set_updated_at();

DROP TABLE IF EXISTS article_categories;
DROP TABLE IF EXISTS article_tags;
DROP TABLE IF EXISTS article_assets;
DROP TABLE IF EXISTS article_processing_logs;
DROP TABLE IF EXISTS outbox_events;
DROP TABLE IF EXISTS url_seen;
DROP TABLE IF EXISTS articles;
