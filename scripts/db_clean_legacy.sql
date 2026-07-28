-- 一次性清理脚本: 删除旧 public 表/枚举 + 现有 gateway/rag schema + 重置 migrate 版本
-- 用途: 已有旧库(跑到旧 0010)不想 `docker compose down -v` 丢卷时, 先跑本脚本,
--       再 `docker compose up -d` 让 migrate 重新应用新的 0001_init。
-- 运行(WSL 内):
--   docker compose --env-file deploy/.env -f deploy/docker-compose.yml exec -T postgres \
--     psql -U kbuser -d kb_capture < scripts/db_clean_legacy.sql
-- 或: psql "postgres://kbuser:kbpass@localhost:5432/kb_capture" -f scripts/db_clean_legacy.sql

-- 旧 public 表(Phase 4 旧实现, 已废弃)
DROP TABLE IF EXISTS public.processed_commands CASCADE;
DROP TABLE IF EXISTS public.rag_questions CASCADE;
DROP TABLE IF EXISTS public.chunks CASCADE;
DROP TABLE IF EXISTS public.notes CASCADE;
DROP TABLE IF EXISTS public.outbox CASCADE;
DROP TABLE IF EXISTS public.tasks CASCADE;

-- 旧枚举类型
DROP TYPE IF EXISTS public.task_status CASCADE;
DROP TYPE IF EXISTS public.sync_status CASCADE;
DROP TYPE IF EXISTS public.rag_status CASCADE;
DROP TYPE IF EXISTS public.outbox_status CASCADE;
DROP TYPE IF EXISTS public.rag_question_status CASCADE;

-- 现有 gateway/rag schema(由新 0001_init 重建)
DROP SCHEMA IF EXISTS gateway CASCADE;
DROP SCHEMA IF EXISTS rag CASCADE;

-- 重置 golang-migrate 版本追踪, 使 migrate 从 0001 重新应用
TRUNCATE TABLE public.schema_migrations;

\echo '旧表/枚举已删除, gateway/rag schema 已清, schema_migrations 已重置。'
\echo '下一步: docker compose --env-file deploy/.env -f deploy/docker-compose.yml up -d  (migrate 会应用新 0001_init)'
