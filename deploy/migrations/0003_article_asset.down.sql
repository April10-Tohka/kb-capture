DROP INDEX IF EXISTS rag.uq_url_state_article_id;
ALTER TABLE rag.url_state DROP COLUMN IF EXISTS ai_generated_at;
ALTER TABLE rag.url_state DROP COLUMN IF EXISTS ai_metadata_version;
ALTER TABLE rag.url_state DROP COLUMN IF EXISTS article_path;
ALTER TABLE rag.url_state DROP COLUMN IF EXISTS article_id;
ALTER TABLE rag.url_state DROP COLUMN IF EXISTS author;
