-- 知识库素材抓取助手 — notes 表查询 (Phase 4 补偿扫描用)
-- 补偿扫描: 只扫描 sync_*_status='failed' 的笔记(不含 pending —— pending 视为处理中/未尝试)。
-- name: ListSyncFailedNotes :many
SELECT id, sync_feishu_status, sync_obsidian_status, updated_at
FROM notes
WHERE sync_feishu_status = 'failed' OR sync_obsidian_status = 'failed'
ORDER BY updated_at ASC
LIMIT (sqlc.arg(lim));

-- 补偿扫描: 将 failed 的同步状态翻回 pending(成功的状态保持不变),
-- 避免与补偿扫描反复撞车; Python 消费 article.sync 后会写回 success/failed。
-- name: ResetFailedSync :exec
UPDATE notes
SET sync_feishu_status = CASE WHEN sync_feishu_status = 'failed' THEN 'pending' ELSE sync_feishu_status END,
    sync_obsidian_status = CASE WHEN sync_obsidian_status = 'failed' THEN 'pending' ELSE sync_obsidian_status END,
    updated_at = now()
WHERE id = @id;
