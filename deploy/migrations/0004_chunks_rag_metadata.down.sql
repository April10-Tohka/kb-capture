-- Phase 7 回滚：删除 RAG 元数据列与 qdrant_id 唯一索引。
DROP INDEX IF EXISTS idx_chunks_qdrant_id;
ALTER TABLE chunks DROP COLUMN IF EXISTS chunk_type;
ALTER TABLE chunks DROP COLUMN IF EXISTS heading;
