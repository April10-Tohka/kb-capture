#!/bin/bash
# Phase 0: 确保 4 个 Kafka topic 存在 (key=url_hash, replication-factor=1 单机)
set -e

BOOTSTRAP="kafka:9092"
TOPICS="article.tasks article.tasks.retry article.tasks.dlq article.sync"

for t in $TOPICS; do
  kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --create \
    --if-not-exists \
    --topic "$t" \
    --partitions 3 \
    --replication-factor 1
  echo "ensured topic: $t"
done

echo "all kafka topics ready"
