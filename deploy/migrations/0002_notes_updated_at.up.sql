-- Phase 4 补偿扫描需要按"最近一次失败时间"排序(FIFO),
-- 且 ResetFailedSync 会写 updated_at = now() 触发行重排, 因此给 notes 补 updated_at。
ALTER TABLE notes ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now();
