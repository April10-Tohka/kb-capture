-- 镜像 feishu-gateway/migrations/0001_init.sql, 供现有 migrate 容器自动应用。
-- 两者内容保持一致; 修改时同步两处。schema=gateway 与既有 public 表隔离。
CREATE SCHEMA IF NOT EXISTS gateway;

CREATE TABLE IF NOT EXISTS gateway.url_seen (
    url                 TEXT PRIMARY KEY,
    first_seen_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_enqueued_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    seen_count          INT NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS gateway.outbox_events (
    id              BIGSERIAL PRIMARY KEY,
    topic           TEXT NOT NULL,
    message_key     TEXT NOT NULL,
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending',
    retry_count     INT NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at         TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_outbox_pending ON gateway.outbox_events (id) WHERE status = 'pending';
