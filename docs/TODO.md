# 待办清单（TODO）

> 记录尚未开始、计划后续处理的事项。
> 状态：`pending`（未开始）/ `doing`（进行中）/ `done`（已完成）。
> 注意：本清单仅收录**真正未来要做的**事项；已闭环/已修复项见 `docs/inventory.md` 的变更记录。

---

## [pending] 飞书笔记同步幂等：避免重推产生重复文档

**提出时间**：2026-07-20（Q3 实现 `article.sync` 补偿链路时确认的设计限制）

**问题**
`python/worker/stages/d_push_feishu.py` 的 `push_to_feishu()` 每次调用都会**新建一篇**飞书知识库文档（docx）。
因此在下列场景会产生重复文档：

- 正常首次生成笔记 → 1 篇；
- 飞书同步失败 → Go `compensate` 重投 → `worker_sync` 重推 → 又新建 1 篇；
- 多次失败重试（最多 `MAX_SYNC_ATTEMPTS=5` 次）期间，可能新建多篇内容相同的飞书文档。

对比：Obsidian 是按 `[title].md` 文件名覆盖写，不存在重复问题。命令链路（`feishu_router`）的发消息是幂等的（靠 `processed_commands` 去重），也不涉及重复文档。

**期望改进**
让飞书同步变为「幂等更新已有文档」而非每次新建：

- `notes` 表已存 `feishu_url`（含 doc token / obj_token），重推时若已有文档则**更新**该文档内容，而非新建；
- 需要查阅飞书文档 OpenAPI（更新文档 / 块编辑接口）确认最小改动路径，再改 `push_to_feishu` 与 `worker_sync._resync_feishu`（首次写 vs 重推更新）。

**计划**
等用户查看飞书相关 API 文档后再处理。用户原话：「后续我看飞书相关的 api 文档后再来处理」。

**关联文件**
- `python/worker/stages/d_push_feishu.py`（`push_to_feishu` 当前每次新建）
- `python/worker/worker_sync.py`（`_resync_feishu` 复用 `push_to_feishu`）
- `python/worker/process.py`（首次 `d_push_feishu` 阶段）
- `docs/inventory.md`（notes 字段说明、article.sync 链路说明）

**建议验收标准**
- 同一 note 多次同步（含重试）只产生 1 篇飞书文档；
- 后续同步更新文档内容而非新建；
- 保留现有「失败可重试 / 达上限置 `dead` + 进 `notes.sync.dlq`」行为不变。
