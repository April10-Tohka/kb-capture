-- feishu-gateway 初始化迁移 (见 docs/feishu_rag_gateway_design.md §2.3)
-- 幂等: 可重复执行(psql -f)。gateway schema 与 Python 侧(rag schema / public)隔离,
-- Go 与 Python 除 Kafka 外无表级耦合。
CREATE SCHEMA IF NOT EXISTS gateway;

-- 去重判定表: 记录一个"归一化后的URL"最近一次被成功入队的时间
CREATE TABLE IF NOT EXISTS gateway.url_seen (
    url                 TEXT PRIMARY KEY,
    first_seen_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_enqueued_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    seen_count          INT NOT NULL DEFAULT 1
);

-- Outbox 表: Go 侧本地事务写入, relay 后台轮询投递到 Kafka
CREATE TABLE IF NOT EXISTS gateway.outbox_events (
    id              BIGSERIAL PRIMARY KEY,
    topic           TEXT NOT NULL,                          -- 目前固定 'rag.url.ingest'
    message_key     TEXT NOT NULL,                          -- 归一化 url, 作为 kafka key
    payload         JSONB NOT NULL,                         -- 第1节定义的完整 value
    status          TEXT NOT NULL DEFAULT 'pending',        -- pending / sent / failed
    retry_count     INT NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at         TIMESTAMPTZ
);
-- 部分索引: 只索引 pending 行, relay 扫描高效; WHERE 谓词与查询条件一致。
CREATE INDEX IF NOT EXISTS idx_outbox_pending ON gateway.outbox_events (id) WHERE status = 'pending';
