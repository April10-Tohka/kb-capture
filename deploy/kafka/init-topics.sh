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
# topic 名的"唯一真相源"是 contracts/kafka_topics.md; 修改时同步:
#   - feishu-gateway/internal/kafkaio/topics.go (Go 网关)
#   - rag_pipeline/kafka_io/topics.py          (Python RAG 管道, 待开发)
# rag.* : 新设计(feishu-gateway + rag_pipeline)的 topic 链(见 docs/feishu_rag_gateway_design.md / docs/rag_offline_pipeline_qdrant.md)
# 其余  : 旧 go/ + python/ 遗留 topic, 在 Python 侧按新设计重建前保留不删。
TOPICS="rag.url.ingest rag.content.fetched rag.fetch.failed rag.article.ready rag.article.failed rag.chunk.ready rag.extract.failed rag.embed.failed rag.url.completed article.tasks article.tasks.process article.tasks.retry article.tasks.dlq article.sync notes.sync.dlq feishu.rag feishu.rag.results"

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
