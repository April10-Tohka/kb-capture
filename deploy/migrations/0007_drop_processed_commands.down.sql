CREATE TABLE IF NOT EXISTS processed_commands (
  message_id  text PRIMARY KEY,
  chat_id     text,
  command     text,
  args        text,
  status      text NOT NULL DEFAULT 'done',
  error       text,
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_processed_commands_created ON processed_commands(created_at);
