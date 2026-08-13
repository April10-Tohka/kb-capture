// Package main — 飞书网关入口(骨架占位)。
//
// 代码阶段将在此实现:
//  1. 加载配置(env)
//  2. 启动飞书事件监听(长连接), 消息内提取 URL → 归一化 → 判重 + 建 articles 行 + 写 outbox
//  3. 启动 outbox relay 后台循环, 投递 submitted 事件到 Kafka
package main

import "log"

func main() {
	log.Println("kb-capture gateway skeleton: 待实现(飞书事件监听 + outbox relay)")
}
