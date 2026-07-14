-- 知识库素材抓取助手 — 初始 schema (Phase 0)
-- golang-migrate 格式: 本文件由 `migrate up` 应用一次, 版本记入 schema_migrations。

CREATE EXTENSION IF NOT EXISTS pgcrypto;   -- gen_random_uuid() 等

-- ===================== 枚举类型 =====================
DO $$ BEGIN
  CREATE TYPE task_status AS ENUM ('pending','processing','done','failed','dead','retry_scheduled');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
  CREATE TYPE sync_status AS ENUM ('pending','success','failed');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
  CREATE TYPE rag_status AS ENUM ('pending','success','failed');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
  CREATE TYPE outbox_status AS ENUM ('pending','sent');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

-- ===================== tasks: 摄取队列 + 生命周期(即「本地消息表」) =====================
CREATE TABLE IF NOT EXISTS tasks (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  url             text NOT NULL,
  url_hash        text NOT NULL,
  source          text,
  status          task_status NOT NULL DEFAULT 'pending',
  retry_count     int NOT NULL DEFAULT 0,
  last_error      text,
  payload         jsonb,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  next_attempt_at timestamptz
);
-- 去重 + 并发安全键: 同 URL 并发插入触发唯一冲突, 由应用层吞掉当重复处理
CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_url_hash ON tasks(url_hash);
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);

-- ===================== notes: 规范笔记(Gemini 产物, 每任务一行 1:1) =====================
CREATE TABLE IF NOT EXISTS notes (
  id                   uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  task_id              uuid NOT NULL UNIQUE REFERENCES tasks(id),
  title                text,
  source_url           text,
  markdown             text,
  tags                 text[],
  ai_summary           text,
  qa_jsonb             jsonb,
  feishu_url           text,
  obsidian_path        text,
  sync_feishu_status   sync_status NOT NULL DEFAULT 'pending',
  sync_obsidian_status sync_status NOT NULL DEFAULT 'pending',
  rag_status           rag_status  NOT NULL DEFAULT 'pending',
  created_at           timestamptz NOT NULL DEFAULT now()
);

-- ===================== chunks: RAG 切片 + Milvus 实体引用(向量存 Milvus, 不在此) =====================
CREATE TABLE IF NOT EXISTS chunks (
  id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  note_id     uuid NOT NULL REFERENCES notes(id) ON DELETE CASCADE,
  chunk_index int  NOT NULL,
  content     text,
  milvus_id   text,
  UNIQUE (note_id, chunk_index)
);
CREATE INDEX IF NOT EXISTS idx_chunks_note_id ON chunks(note_id);

-- ===================== outbox: Transactional Outbox(与 tasks 同事务写) =====================
CREATE TABLE IF NOT EXISTS outbox (
  id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  topic      text NOT NULL,
  key        text NOT NULL,          -- = url_hash, 保证 Kafka 幂等分区/去重
  payload    jsonb NOT NULL,
  status     outbox_status NOT NULL DEFAULT 'pending',
  created_at timestamptz NOT NULL DEFAULT now(),
  sent_at    timestamptz
);
CREATE INDEX IF NOT EXISTS idx_outbox_status ON outbox(status);
