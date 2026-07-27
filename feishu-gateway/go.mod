// feishu-gateway — 飞书群驱动个人知识库的 Go 网关。
// 职责(见 docs/feishu_rag_gateway_design.md §2):
//   - 飞书 WS 长连接收群消息 → 提取/归一化 URL
//   - 带冷却窗口的去重 + Transactional Outbox(同一本地事务)
//   - relay 后台循环: outbox(pending) → Kafka(rag.url.ingest) → 标 sent
// Go 与 Python(RAG 离线管道)除 Kafka 外无任何直接耦合。
module feishu-gateway

go 1.25.5

require (
	github.com/jackc/pgx/v5 v5.10.0
	github.com/joho/godotenv v1.5.1
	github.com/larksuite/oapi-sdk-go/v3 v3.9.9
	github.com/segmentio/kafka-go v0.4.51
)

require (
	github.com/gogo/protobuf v1.3.2 // indirect
	github.com/gorilla/websocket v1.5.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	github.com/klauspost/compress v1.15.9 // indirect
	github.com/pierrec/lz4/v4 v4.1.15 // indirect
	golang.org/x/sync v0.17.0 // indirect
	golang.org/x/text v0.29.0 // indirect
)
