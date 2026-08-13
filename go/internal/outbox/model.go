// Package outbox — Transactional Outbox(骨架占位)。
//
// Go 在「判重 + 创建 articles 行」的同一本地事务内写入 outbox_events 待发送事件,
// 由 relay 后台循环异步投递到 Kafka, 保证消息不丢失。
// 见 contracts/database/database_schema.md「outbox_events 事务发件箱表」。
package outbox

// TODO(代码阶段): 定义 Event / payload / EnqueueResult 等类型
