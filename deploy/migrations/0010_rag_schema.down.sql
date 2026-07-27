DROP TRIGGER IF EXISTS trg_url_state_updated ON rag.url_state;
DROP FUNCTION IF EXISTS rag.set_updated_at();
DROP TABLE IF EXISTS rag.processing_failures;
DROP TABLE IF EXISTS rag.chunk_registry;
DROP TABLE IF EXISTS rag.url_state;
DROP SCHEMA IF EXISTS rag;
