-- Phase 7: chunks 表补充 RAG 分块元数据列 + qdrant_id 唯一索引。
-- chunk_type: summary / section / qa（切片来源，便于检索与回溯）
-- heading:   该分块所属标题（section 类型才有，其余为空）
-- qdrant_id 唯一索引：配合确定性 point id + 整篇重建，保证幂等无重复行。
ALTER TABLE chunks ADD COLUMN IF NOT EXISTS chunk_type text;
ALTER TABLE chunks ADD COLUMN IF NOT EXISTS heading text;
CREATE UNIQUE INDEX IF NOT EXISTS idx_chunks_qdrant_id ON chunks(qdrant_id);
