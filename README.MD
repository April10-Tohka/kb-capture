# kb-capture（知识库素材抓取助手）

飞书群消息驱动的素材抓取 Agent：飞书群丢链接 → 抓取清洗正文 → Gemini 生成结构化笔记 → PostgreSQL 唯一权威源 + 飞书 Wiki / Obsidian 派生输出。

## 环境

- **代码位置**：WSL Debian（`\\wsl$\Debian\home\tohka\kb-capture\`，WSL 内路径 `/home/tohka/kb-capture`）
- 宿主机：Windows 10（Minato）
- 运行时：WSL Debian 内原生 docker engine（非 Docker Desktop）
- 网络：WSL IP 方案（`KAFKA_ADVERTISED_HOST` = WSL IP）

## 技术栈

- Go：基础设施（飞书 WS 接入、校验去重、Outbox 双写、relay/补偿/调度）
- Python：AI 流水线（消费 `article.tasks`、抓取/LLM、落库 notes、RAG）
- Kafka（4 topic）+ PostgreSQL + Milvus（向量）

## 目录

- `go/`：Go 服务（ingest / relay / compensate / scheduler / feishu）
- `python/`：Python worker + API（Phase 5+）
- `deploy/`：docker-compose、migrations、kafka 初始化脚本、`.env`
- `docs/`：architecture.md、implementation-plan.md
- `main.py`：原始 Python demo（升级前参考）

## 同步说明

本目录由宿主机 `C:\Users\Minato\Desktop\知识库素材抓取助手` 同步而来（跳过 `.workbuddy` / `.idea` / `.git`）。
如需 git 历史，在 WSL 内重新 `git clone` 或 `git init` 后接回远端。

## 进度

- 已落地：Phase 0–4（Go 侧：存储主权、Outbox 双写、飞书接入、校验去重、relay/补偿/调度）
- 下一步：Phase 5（Python 消费 `article.tasks` + 抓取/LLM/持久化 notes）
