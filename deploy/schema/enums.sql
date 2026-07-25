-- 本文件仅供 sqlc 解析枚举类型, 不进 golang-migrate(目录非 migrations, 不会被 up 执行)。
-- 迁移中枚举用 DO $$ 块创建(因 PG 不支持 CREATE TYPE IF NOT EXISTS), 那部分对 sqlc 不可见,
-- 故在此显式声明, 使 repo 生成的枚举列为强类型(如 TaskStatus)而非 interface{}。

CREATE TYPE task_status AS ENUM ('pending','processing','done','failed','dead','retry_scheduled');
CREATE TYPE sync_status AS ENUM ('pending','success','failed','dead');
CREATE TYPE rag_status AS ENUM ('pending','success','failed');
CREATE TYPE outbox_status AS ENUM ('pending','sent');
CREATE TYPE rag_question_status AS ENUM ('pending','done','failed');
