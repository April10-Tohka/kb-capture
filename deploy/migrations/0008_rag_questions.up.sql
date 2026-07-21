-- @机器人 RAG 问答：提问记录表（方案 A + A2：Kafka 往返，Go 管飞书 I/O）
-- 注意：rag_status 枚举名已被 notes 表占用(0001_init)，此处用 rag_question_status 避免冲突。

CREATE TYPE rag_question_status AS ENUM ('pending', 'done', 'failed');

CREATE TABLE rag_questions (
  id          UUID PRIMARY KEY,                       -- rag_question_id（内部关联键，Python 只见到它）
  message_id  TEXT NOT NULL DEFAULT '',              -- 飞书消息 id，Go 私有，永不出 Go（'' 表示尚未发"思考中"）
  chat_id     TEXT NOT NULL,                         -- 提问所在群
  question    TEXT NOT NULL,                         -- @机器人 时清洗后的问题文本
  answer      TEXT,                                  -- Go 收到结果后回填（审计/重放用）
  rag_status  rag_question_status NOT NULL DEFAULT 'pending',
  attempts    INT NOT NULL DEFAULT 0,                -- RAG 生成重试计数，上限 3
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_rag_questions_status ON rag_questions(rag_status);
