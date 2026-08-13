// Package dedup — URL 冷却窗口去重(骨架占位)。
//
// 基于 url_seen 表(UPSERT + 冷却时间比较)判定是否应入队;
// 与 articles.uk_url(防止重复资产)互补, 本表在 URL 进入管道之前做去重。
// 见 contracts/database/database_schema.md「url_seen URL 去重表」。
package dedup

// TODO(代码阶段): 实现冷却窗口去重判定
