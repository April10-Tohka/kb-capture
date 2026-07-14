// 知识库素材抓取助手 — Go 服务依赖清单
// Go 职责(基础设施): 飞书 WS 长连接收事件 + 发群消息(回检索答案)。
//   NOTE: Go 不写飞书知识库文档 —— 写 Wiki / Obsidian 是 Python 的活(lark-oapi)。
// sqlc 是代码生成工具(go install github.com/sqlc-dev/sqlc/cmd/sqlc@latest),
//   非运行时依赖, 不列入 require; 其生成的代码依赖下方 pgx/v5 执行查询。
// 间接依赖的 // indirect 标记将在代码 import 后由 `go mod tidy` 清理。

module kb-capture

go 1.25.5

require (
	github.com/google/uuid v1.6.0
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
