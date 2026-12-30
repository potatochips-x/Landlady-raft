# syntax=docker/dockerfile:1

# ---------- 构建阶段：静态编译一个不依赖 libc 的 Linux 二进制 ----------
FROM golang:1.23-alpine AS build

ARG VERSION=dev
WORKDIR /src

# 先复制依赖清单，让 go mod download 这一层可以被缓存。
COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal
COPY pkg ./pkg

RUN CGO_ENABLED=0 go build \
    -trimpath \
    -ldflags="-s -w -X main.version=${VERSION}" \
    -o /out/landlady \
    ./cmd/landlady

# ---------- 运行阶段：只带二进制、CA 证书和一个非 root 用户 ----------
FROM alpine:3.21

RUN apk add --no-cache ca-certificates \
    && addgroup -S -g 10001 landlady \
    && adduser -S -D -H -u 10001 -G landlady -h /var/lib/landlady landlady \
    && mkdir -p /var/lib/landlady/data \
    && chown -R landlady:landlady /var/lib/landlady

COPY --from=build /out/landlady /usr/local/bin/landlady

USER landlady
WORKDIR /var/lib/landlady

# 7946 是 Raft 节点间通信；8080 是 HTTP 管理接口。
EXPOSE 7946 8080

ENTRYPOINT ["/usr/local/bin/landlady"]
