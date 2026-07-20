-- 降级：删除新增列。
-- 'dead' 枚举值 PG 不支持 DROP VALUE（需重建类型），此处不清枚举，仅把 dead 翻回 failed 以免悬挂。
ALTER TABLE notes DROP COLUMN IF NOT EXISTS sync_feishu_attempts;
ALTER TABLE notes DROP COLUMN IF NOT EXISTS sync_obsidian_attempts;
UPDATE notes SET sync_feishu_status = 'failed' WHERE sync_feishu_status = 'dead';
UPDATE notes SET sync_obsidian_status = 'failed' WHERE sync_obsidian_status = 'dead';
