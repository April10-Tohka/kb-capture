-- 回滚: qdrant_id 改回 milvus_id
ALTER TABLE chunks RENAME COLUMN qdrant_id TO milvus_id;
