-- 回滚 0001_init: 反向删除(先子后父, 先类型后表)
DROP TABLE IF EXISTS outbox;
DROP TABLE IF EXISTS chunks;
DROP TABLE IF EXISTS notes;
DROP TABLE IF EXISTS tasks;

DROP TYPE IF EXISTS outbox_status;
DROP TYPE IF EXISTS rag_status;
DROP TYPE IF EXISTS sync_status;
DROP TYPE IF EXISTS task_status;
