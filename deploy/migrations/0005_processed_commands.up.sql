-- Phase 9: 飞书命令幂等去重表。
-- 消费 feishu.commands 时按 message_id(= 飞书消息 id, 也是 Kafka key) 去重,
-- 避免 earliest 重放 / 崩溃前未提交 offset 导致的重复回复发飞书群。
CREATE TABLE IF NOT EXISTS processed_commands (
  message_id  text PRIMARY KEY,
  chat_id     text,
  command     text,
  args        text,
  status      text NOT NULL DEFAULT 'done',   -- done / failed
  error       text,
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_processed_commands_created ON processed_commands(created_at);
