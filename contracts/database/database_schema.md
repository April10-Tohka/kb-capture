> **重要声明**
> 本文档定义了项目核心数据库的表结构。
> 所有数据库变更（DDL）必须以此文档为基准。数据库迁移脚本应据此生成。

---

# articles 文章请求主表

## 元信息

- **描述**：文章请求的主表，记录用户提交的原始URL和整体处理状态。是整个处理流程的根实体。
- **引擎**：PostgreSQL

## 字段定义

| 字段名        | 类型          | 是否 null | 默认值            | 注释                                        |
| :------------ | :------------ | :-------- | :---------------- | :------------------------------------------ |
| id            | UUID          | false     | gen_random_uuid() | 主键                                        |
| url           | VARCHAR(2048) | false     |                   | 归一化后的URL（去除跟踪参数、统一协议域名） |
| raw_url       | VARCHAR(2048) | false     |                   | 用户原始输入的URL                           |
| user_id       | VARCHAR(64)   | false     |                   | 飞书用户 Open ID                            |
| status        | VARCHAR(32)   | false     | 'pending'         | 处理状态                                    |
| error_message | TEXT          | true      | null              | 失败原因记录                                |
| retry_count   | INTEGER       | false     | 0                 | 重试次数                                    |
| processed_at  | TIMESTAMPTZ   | true      | null              | 实际处理完成时间                            |
| created_at    | TIMESTAMPTZ   | false     | NOW()             | 创建时间（收藏时间）                        |
| updated_at    | TIMESTAMPTZ   | false     | NOW()             | 更新时间                                    |

## 索引

- PRIMARY KEY (`id`)
- UNIQUE INDEX `uk_url` (`url`) - _防止同一篇文章重复提交_
- INDEX `idx_user_id` (`user_id`)
- INDEX `idx_status` (`status`) - _便于轮询处理任务_

---

# article_processing_logs 处理流程日志表

## 元信息

- **描述**：处理流程日志表，记录每个处理阶段的详细信息，便于追踪和调试。支持追加写，不频繁更新。
- **引擎**：PostgreSQL

## 字段定义

| 字段名        | 类型        | 是否 null | 默认值            | 注释                           |
| :------------ | :---------- | :-------- | :---------------- | :----------------------------- |
| id            | UUID        | false     | gen_random_uuid() | 主键                           |
| article_id    | UUID        | false     |                   | 关联到文章主表 (t_articles.id) |
| stage         | VARCHAR(32) | false     |                   | 处理阶段                       |
| status        | VARCHAR(32) | false     |                   | 阶段状态                       |
| input_data    | JSONB       | true      | null              | 阶段输入数据（或元数据引用）   |
| output_data   | JSONB       | true      | null              | 阶段输出数据（或结果引用）     |
| error_message | TEXT        | true      | null              | 错误堆栈或信息                 |
| started_at    | TIMESTAMPTZ | false     | NOW()             | 阶段开始时间                   |
| completed_at  | TIMESTAMPTZ | true      | null              | 阶段结束时间                   |
| created_at    | TIMESTAMPTZ | false     | NOW()             | 日志记录创建时间               |

## 索引

- PRIMARY KEY (`id`)
- INDEX `idx_article_id` (`article_id`)
- INDEX `idx_stage` (`stage`)

---

# article_assets 知识资产表

## 元信息

- **描述**：最终生成的知识资产表，用户真正阅读和查询的“图书馆”馆藏。存储结构化后的AI处理结果。
- **引擎**：PostgreSQL

## 字段定义

| 字段名       | 类型          | 是否 null | 默认值            | 注释                           |
| :----------- | :------------ | :-------- | :---------------- | :----------------------------- |
| id           | UUID          | false     | gen_random_uuid() | 主键，资产唯一标识             |
| article_id   | UUID          | false     |                   | 关联到文章主表 (t_articles.id) |
| title        | VARCHAR(512)  | true      | null              | 文章标题                       |
| author       | VARCHAR(128)  | true      | null              | 作者                           |
| published_at | DATE          | true      | null              | 文章发布日期                   |
| saved_at     | TIMESTAMPTZ   | false     | NOW()             | 收藏时间                       |
| original_url | VARCHAR(2048) | true      | null              | 原始链接                       |
| summary      | TEXT          | true      | null              | AI 摘要                        |
| category     | VARCHAR(64)   | true      | null              | 技术分类                       |
| core_points  | JSONB         | true      | null              | 核心知识点                     |
| note_content | TEXT          | true      | null              | AI 重新整理后的知识笔记        |
| full_text    | TEXT          | true      | null              | 清洗后的原文全文               |
| created_at   | TIMESTAMPTZ   | false     | NOW()             | 创建时间                       |
| updated_at   | TIMESTAMPTZ   | false     | NOW()             | 更新时间                       |

## 索引

- PRIMARY KEY (`id`)
- UNIQUE INDEX `uk_article_id` (`article_id`) - _与主表一对一关系_
- INDEX `idx_category` (`category`) - _用于分类筛选_
- INDEX `idx_created_at` (`created_at`) - _用于按时间排序浏览_

---

# article_tags 标签表

## 元信息

- **描述**：标签表，实现资产与标签的多对多关系。
- **引擎**：PostgreSQL

## 字段定义

| 字段名     | 类型        | 是否 null | 默认值            | 注释                               |
| :--------- | :---------- | :-------- | :---------------- | :--------------------------------- |
| id         | UUID        | false     | gen_random_uuid() | 主键                               |
| asset_id   | UUID        | false     |                   | 关联到资产表 (t_article_assets.id) |
| name       | VARCHAR(64) | false     |                   | 标签名称（如 “数据库”, “内核”）    |
| created_at | TIMESTAMPTZ | false     | NOW()             | 创建时间                           |

## 索引

- PRIMARY KEY (`id`)
- INDEX `idx_asset_id` (`asset_id`)
- INDEX `idx_name` (`name`)

---

# article_categories 分类表

## 元信息

- **描述**：分类表，用于对知识笔记进行分类管理。系统级字典或用户自定义分类。
- **引擎**：PostgreSQL

## 字段定义

| 字段名      | 类型         | 是否 null | 默认值            | 注释                      |
| :---------- | :----------- | :-------- | :---------------- | :------------------------ |
| id          | UUID         | false     | gen_random_uuid() | 主键                      |
| name        | VARCHAR(64)  | false     |                   | 分类名称（如 “后端架构”） |
| description | VARCHAR(255) | true      | null              | 分类描述                  |
| created_at  | TIMESTAMPTZ  | false     | NOW()             | 创建时间                  |
| updated_at  | TIMESTAMPTZ  | false     | NOW()             | 更新时间                  |

## 索引

- PRIMARY KEY (`id`)
- UNIQUE INDEX `uk_name` (`name`) - _分类名唯一_
