// Package relay — outbox 后台投递循环(骨架占位)。
//
// 代码阶段将实现: 固定周期 + poke 唤醒双触发; 每轮
// BEGIN → FetchPending → 逐条 producer.Send → MarkSent/MarkFailed → COMMIT。
// 发送失败不丢弃、保持 pending 等下一轮重试。
package relay

// TODO(代码阶段): 实现 relay 后台循环
