-- 向量库由 Milvus 改为 Qdrant: chunks 表的向量实体引用列随之改名。
-- (Phase 0 选型变更; 此时库内尚无业务数据, 直接 RENAME 零风险)
ALTER TABLE chunks RENAME COLUMN milvus_id TO qdrant_id;
