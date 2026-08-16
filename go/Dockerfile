# 飞书网关 — 多阶段构建镜像
#
# 用法(由 deploy/docker-compose.yml 的 go-gateway 服务 build 触发):
#   docker compose --env-file deploy/.env.dev -f deploy/docker-compose.yml build go-gateway
#
# 设计要点:
#   - 多阶段: golang builder 编译 → 精简 alpine runtime(带 ca-certificates 供飞书 HTTPS、tzdata 供时区)。
#   - CGO_ENABLED=0: 纯静态二进制(pgx v5 / sarama / larksuite websocket 均无 C 依赖)。
#   - 镜像内不含任何 .env 文件(敏感信息), 配置全部由 compose 注入环境变量;
#     容器内无 .env 时 config.Load 静默跳过文件加载(见 go/internal/config/config.go)。

# ---------- 构建阶段 ----------
FROM golang:1.25-alpine AS builder

WORKDIR /src

# 先拷贝依赖清单, 利用构建缓存
COPY go.mod go.sum ./
RUN go mod download

# 再拷贝源码并编译
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway

# ---------- 运行阶段 ----------
FROM alpine:3.20

# ca-certificates: 飞书 API/WebSocket 走 HTTPS 出网必需
# tzdata: 容器内时区数据(否则日志时间可能偏差)
RUN apk add --no-cache ca-certificates tzdata

WORKDIR /app
COPY --from=builder /out/gateway /app/gateway

ENTRYPOINT ["./gateway"]
