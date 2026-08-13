// Package outbox — 事务编排服务(骨架占位)。
//
// 代码阶段将实现: EnqueueURL —— 在单一本地事务内完成
// 「url_seen 冷却判重 + 创建 articles 行(status=pending) + 写入 outbox_events」。
package outbox

// TODO(代码阶段): 实现判重 + 建文章行 + 写 outbox 的原子编排
