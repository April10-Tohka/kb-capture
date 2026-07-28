-- 回滚 0001_init: 按依赖逆序删除(先触发器/函数, 再表, 再 schema)
DROP TRIGGER IF EXISTS trg_url_state_updated ON rag.url_state;
DROP FUNCTION IF EXISTS rag.set_updated_at();
DROP TABLE IF EXISTS rag.processing_failures;
DROP TABLE IF EXISTS rag.chunk_registry;
DROP TABLE IF EXISTS rag.url_state;
DROP TABLE IF EXISTS gateway.outbox_events;
DROP TABLE IF EXISTS gateway.url_seen;
DROP SCHEMA IF EXISTS rag;
DROP SCHEMA IF EXISTS gateway;
