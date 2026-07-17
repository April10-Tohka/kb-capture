# Phase 9 端到端可靠性演练

目标：验证知识库摄取链路的 **幂等 / 重试 / DLQ** 三道可靠性保障在真实基础设施下成立。

## 前置条件

1. `docker compose -f deploy/docker-compose.yml --env-file deploy/.env up -d` 全绿
   （postgres/kafka/qdrant 健康，migrate 已把 0005 的 `processed_commands` 表建好）。
2. Go 服务在跑：`bash scripts/start_go.sh`。
3. Python 三个进程在跑：`bash scripts/start_python.sh`
   （实际是 `api/server.py` + `worker/feishu_router.py` + `worker/consumer.py`）。
4. 迁移确认：`docker exec kb-postgres psql -U kbuser -d kb_capture -c "SELECT count(*) FROM processed_commands;"` 能执行（表存在即 0005 已应用）。

## 一键自动化演练（推荐）

```bash
cd ~/kb-capture/python && source venv/bin/activate
python tools/drill_phase9.py
# 或指定真实群 chat_id：
python tools/drill_phase9.py --chat-id oc_xxxxxxxx
```

脚本覆盖 4 个场景并打印 `[PASS]/[FAIL]`：

| 场景 | 验证点 | 判定 |
|------|--------|------|
| A 飞书命令幂等 | 同 `message_id` 投两次，`processed_commands` 仅 1 行 | 不向飞书群重复发答案 |
| B 飞书毒消息 | 缺 `chat_id` → 进 `feishu.commands.dlq`，且不写 `processed_commands` | 毒消息被隔离 |
| C 文章摄取幂等 | 同 `url` 投两次，`notes` 仅 1 行 | 重投不建重复笔记 |
| D 文章死链 DLQ | 不可达 URL → 进程内重试 5 次 → 进 `article.tasks.dlq`，`tasks.status='dead'` | 毒链接不卡死消费组 |

退出码：任一 FAIL 即非 0。

> 手工构造消息可用 `python tools/inject.py`（见文件头用法），无需飞书 UI 或真实抓取。

## 手动场景（自动化未覆盖，建议各跑一次）

### M1. 飞书命令重试耗尽（停 Qdrant）
1. 停 Qdrant：`docker stop kb-qdrant`。
2. 飞书群发 `/ask 分库分表后怎么做跨库 Join`，或
   `python tools/inject.py command --message-id M1 --chat-id <cid> --text "/ask 分库分表"`。
3. 观察 `feishu_router` 日志：出现 3 次重试（指数退避）→ `❌ 命令处理失败(已进DLQ)`。
4. 恢复：`docker start kb-qdrant`。
5. 核对：`docker exec kb-kafka ... kafka-console-consumer` 或 AKHQ 看 `feishu.commands.dlq` 有 1 条；
   `SELECT status FROM processed_commands WHERE message_id='M1';` → `failed`。

### M2. 飞书命令重放幂等（offset 回退）
1. 重置消费组到最早：
   ```bash
   docker exec kb-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
     --bootstrap-server localhost:9093 --group feishu-router \
     --topic feishu.commands --reset-offsets --to-earliest --execute
   ```
2. 重启 `feishu_router`（`scripts/start_python.sh` 会拉起）。
3. 日志应出现 `⏭️ 已处理过 message_id=... 跳过（幂等）`，飞书群**不再**收到旧答案重复推送。
4. （可选）把 offset 复位：`--reset-offsets --to-latest --execute` 后再重启。

### M3. 查看死信队列（AKHQ）
- 浏览器开 `http://localhost:8090` → `Topics` → 选 `article.tasks.dlq` 或 `feishu.commands.dlq`
  → `Messages` 查看堆积的失败消息（含 `error` 字段）。
- 运维处理：修正根因后，可手动把 DLQ 消息重新发回原 topic 触发重处理，或直接在 `tasks` 表把
  `status` 从 `dead` 改回 `pending` 并重新注入。

## 关键设计回顾（为什么这样是对的）

- **幂等主键**：飞书命令用 `message_id`（= 飞书消息 id，也是 Kafka key），文章用 `url_hash`。
  两者都在重投时保持不变，去重才有据可依。
- **at-least-once + 消费端幂等**（文章）：先落库再提交 offset；崩溃重投时 `notes` 已存在则跳过，
  不重复调 Gemini、不重复建行。
- **进程内有限重试**（文章，Phase 9 修正）：kafka-python 在「不提交 offset」时**不会**在同进程内
  重投，只在重启/重平衡后重投。因此改为消费循环内直接重试最多 `MAX_RETRIES=5` 次（指数退避），
  超限才进 DLQ。这样一次运行即可跑到 DLQ，无需来回重启。
- **DLQ 提交 offset**：失败消息进 DLQ 后**立即提交**原 offset，避免毒消息在组内无限重投刷屏。
- **飞书命令重试**：在 `_try_handle` 内对发消息做最多 3 次重试；非瞬时错误（权限/scope 类）直接进 DLQ。
