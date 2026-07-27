# feishu-gateway — 多阶段构建
# 构建上下文: 仓库根 (docker build -f feishu-gateway/Dockerfile -t feishu-gateway .)
FROM golang:1.25-alpine AS builder
WORKDIR /src
# 利用层缓存: 先拷依赖清单
COPY feishu-gateway/go.mod feishu-gateway/go.sum* ./
RUN go mod download
COPY feishu-gateway/ ./
# 静态编译(无 cgo), 关闭 CGO_ENABLED 便于 alpine 运行
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway

FROM golang:1.25-alpine AS runtime
# ca-certificates: 飞书 WS / Kafka 需要 TLS 根证书(即便本机用 PLAINTEXT 也无妨)
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=builder /out/gateway /app/gateway
# 迁移文件随镜像分发, 便于容器内 psql 初始化(可选)
COPY feishu-gateway/migrations /app/migrations
ENTRYPOINT ["/app/gateway"]
