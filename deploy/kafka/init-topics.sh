#!/bin/bash
# 依据 contracts/kafka/kafka_topics.md 创建 Topic (kafka-init 一次性任务)
# 业务 topic: {env}.kb-lib.article.{event}.v1 (7 个); rejected 为终结态, 无 DLQ。
# 其余 6 个业务 topic 各有对应 .dlq (共 13 个)。
# 通用配置: partitions=1, replication-factor=1 (本地单节点; 生产按契约调大)。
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
# 环境前缀, 默认 dev
: "${TOPIC_ENV:=dev}"

# topic 名的"唯一真相源"是 contracts/kafka/kafka_topics.md; 修改时同步:
#   - go/internal/kafkaio/topics.go   (Go 网关)
#   - python/kb_pipeline/kafkaio/topics.py (Python 管道)

# 7 个业务 topic: submitted / fetch-requested / fetched / extracted / processed / created / rejected
BUSINESS_EVENTS="submitted fetch-requested fetched extracted processed created rejected"
# 有 DLQ 的 6 个事件(rejected 无 DLQ)
DLQ_EVENTS="submitted fetch-requested fetched extracted processed created"

create_topic() {
  local t="$1"
  "$KAFKA_TOPICS_SH" \
    --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$t" \
    --partitions 1 \
    --replication-factor 1
  echo "ensured topic: $t"
}

for ev in $BUSINESS_EVENTS; do
  create_topic "$TOPIC_ENV.kb-lib.article.$ev.v1"
done

for ev in $DLQ_EVENTS; do
  create_topic "$TOPIC_ENV.kb-lib.article.$ev.v1.dlq"
done

echo "all kb-lib topics ready (env=$TOPIC_ENV)"
