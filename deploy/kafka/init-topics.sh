#!/bin/bash
# Phase 0: 确保 4 个 Kafka topic 存在 (key=url_hash, replication-factor=1 单机)
set -e

# 官方 apache/kafka 镜像的 kafka-topics.sh 不一定在 $PATH(已实测: docker exec 提示 not found),
# 故按候选路径逐个探测, 命中即用。
KAFKA_TOPICS_SH=""
for c in kafka-topics.sh /opt/kafka/bin/kafka-topics.sh /opt/kafka/bin/kafka-topics; do
  if command -v "$c" >/dev/null 2>&1 || [ -x "$c" ]; then
    KAFKA_TOPICS_SH="$c"
    break
  fi
done
if [ -z "$KAFKA_TOPICS_SH" ]; then
  echo "ERROR: 找不到 kafka-topics.sh (已尝试 PATH 与 /opt/kafka/bin)"
  exit 1
fi
echo "using kafka-topics: $KAFKA_TOPICS_SH"

BOOTSTRAP="kafka:9092"
# 以下 topic 名必须与 Go go/internal/kafka/topics.go 与 Python python/common/topics.py 保持一致。
# 若改 topic 名，三处需同步修改，否则生产/消费端会因找不到 topic 而失败。
TOPICS="article.tasks article.tasks.process article.tasks.retry article.tasks.dlq article.sync notes.sync.dlq feishu.commands feishu.commands.dlq"

for t in $TOPICS; do
  "$KAFKA_TOPICS_SH" \
    --bootstrap-server "$BOOTSTRAP" \
    --create \
    --if-not-exists \
    --topic "$t" \
    --partitions 3 \
    --replication-factor 1
  echo "ensured topic: $t"
done

echo "all kafka topics ready"
