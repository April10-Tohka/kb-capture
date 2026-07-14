-- 知识库素材抓取助手 — outbox 表查询 (Transactional Outbox)
-- name: InsertOutbox :one
INSERT INTO outbox (topic, key, payload, status)
VALUES (@topic, @key, @payload, @status)
RETURNING *;

-- name: ListPendingOutbox :many
SELECT * FROM outbox WHERE status = 'pending' ORDER BY created_at ASC LIMIT (sqlc.arg(lim));

-- name: MarkOutboxSent :exec
UPDATE outbox SET status = 'sent', sent_at = now() WHERE id = @id;
