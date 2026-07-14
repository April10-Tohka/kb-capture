-- 知识库素材抓取助手 — tasks 表查询 (Phase 3 去重 + Outbox 写库用)
-- name: InsertTask :one
INSERT INTO tasks (url, url_hash, source, status, payload)
VALUES (@url, @url_hash, @source, @status, @payload)
RETURNING *;

-- name: GetTaskByURLHash :one
SELECT * FROM tasks WHERE url_hash = @url_hash;

-- name: GetTask :one
SELECT * FROM tasks WHERE id = @id;

-- name: UpdateTaskStatus :exec
UPDATE tasks
SET status = @status,
    updated_at = now(),
    last_error = COALESCE(@last_error, last_error),
    retry_count = CASE WHEN @status = 'retry_scheduled' THEN retry_count + 1 ELSE retry_count END,
    next_attempt_at = @next_attempt_at
WHERE id = @id;

-- 重试调度(Phase 4): 捞出到期(retry_scheduled + next_attempt_at<=now)的任务。
-- name: ListDueRetryTasks :many
SELECT id, url, url_hash, payload, retry_count, next_attempt_at
FROM tasks
WHERE status = 'retry_scheduled' AND next_attempt_at <= now()
ORDER BY next_attempt_at ASC
LIMIT (sqlc.arg(lim));

-- 重试调度(Phase 4): 把任务翻回 pending, 清空 next_attempt_at, 交给 relay 重新投递。
-- name: RequeueTask :exec
UPDATE tasks
SET status = 'pending', next_attempt_at = NULL, updated_at = now()
WHERE id = @id;
