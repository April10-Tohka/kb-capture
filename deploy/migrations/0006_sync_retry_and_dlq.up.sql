-- Phase 10 / Q3: article.sync 补偿链路闭环 + 同步重试上限 + notes.sync.dlq
-- 1) sync_status 枚举补 'dead'：
--    PG12+ 允许在事务内 ADD VALUE；golang-migrate 把本文件包在事务中，PG16 支持；
--    新值在本文件内未被任何行使用（仅 ALTER TABLE 引用枚举「类型」而非「值」），安全。
ALTER TYPE sync_status ADD VALUE IF NOT EXISTS 'dead';

-- 2) notes 增加同步重试计数（达上限置 dead 并进 notes.sync.dlq）
ALTER TABLE notes ADD COLUMN IF NOT EXISTS sync_feishu_attempts   integer NOT NULL DEFAULT 0;
ALTER TABLE notes ADD COLUMN IF NOT EXISTS sync_obsidian_attempts integer NOT NULL DEFAULT 0;
