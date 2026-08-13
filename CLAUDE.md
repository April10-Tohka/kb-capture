# CLAUDE.md

## 1. 项目概述

本项目是基于 Go + Python 的双语言开发，用户将技术文章 URL转发到飞书群，系统自动抓取网页、保存网页快照、提取正文、使用 AI生成结构化技术知识笔记，并形成一个长期保存的Article Asset。

## 2.技术栈

- Go
- Python
- PostgreSql
- kafka

## 3.外部文档索引

@contracts/database/database_schema.md
@contracts/kafka/kafka_topics.md

## 4.项目目录规范

- /go：Go 语言服务模块
- /python：Python 语言服务模块
- /contracts：存放项目契约文档

## 5.开发工作流程

1. 输出结果：只输出干净可运行代码，不输出冗余测试代码
2. 校验标准：仅自测主干功能可用、流程通常即可，不校验边界/异常场景

## 6.硬性约束（不可违反）

1. 所有业务`Kafka Topic`必须首先定义在`contracts/kafka/kafka_topics.md`。禁止代码自行创建未定义 Topic。
2. 所有业务数据库表必须首先定义在`contracts/database/database_schema.md`。禁止代码自行创建、修改、删除数据库表字段。
3. 所有业务`Kafka Topic`不允许硬编码字符串，必须用常量进行定义。
