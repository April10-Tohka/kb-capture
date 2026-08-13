// Package outbox — outbox_events 读写(骨架占位)。
//
// 代码阶段将实现: Insert(事务内写 pending 行)、FetchPending(FOR UPDATE SKIP LOCKED)、
// MarkSent / MarkFailed(retry_count++、status 保持 pending)。
package outbox

// TODO(代码阶段): 实现 outbox_events 读写
