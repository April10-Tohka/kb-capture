"""stages — 管道各独立 stage。

每个 stage 是独立 Kafka 消费者, 通过 topic 解耦(见 contracts/kafka/kafka_topics.md)。
运行方式: python -m kb_pipeline.stages.<stage>
"""
