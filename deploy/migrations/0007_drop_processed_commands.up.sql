-- 移除飞书命令幂等表（命令路由已废弃，RAG 入口改为飞书群 @机器人）
DROP TABLE IF EXISTS processed_commands;
