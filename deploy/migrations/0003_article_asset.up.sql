-- url_state 扩展 Article Asset 字段(见 docs/temp.md §19)
-- article_id: ULID, Article 主键(1:1 url_state, 时间排序)
-- article_path: data/library/articles/{article_id} 路径
-- ai_metadata_version: AI 知识整理版本(1=初版, 未来重生成递增)
-- ai_generated_at: P0 成功标志(Article Asset 就绪时间)
ALTER TABLE rag.url_state ADD COLUMN IF NOT EXISTS author TEXT;
ALTER TABLE rag.url_state ADD COLUMN IF NOT EXISTS article_id TEXT;
ALTER TABLE rag.url_state ADD COLUMN IF NOT EXISTS article_path TEXT;
ALTER TABLE rag.url_state ADD COLUMN IF NOT EXISTS ai_metadata_version INT;
ALTER TABLE rag.url_state ADD COLUMN IF NOT EXISTS ai_generated_at TIMESTAMPTZ;

-- article_id 唯一(一个 article_id 只对应一个 article asset)
CREATE UNIQUE INDEX IF NOT EXISTS uq_url_state_article_id
    ON rag.url_state(article_id) WHERE article_id IS NOT NULL;
