FROM golang:1.26-alpine AS builder
WORKDIR /app
ARG GOPROXY=https://goproxy.cn,https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY}

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/hookrelay ./cmd/hookrelay \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mock-receiver ./cmd/mock-receiver

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=builder /out/hookrelay /app/hookrelay
COPY --from=builder /out/mock-receiver /app/mock-receiver
COPY configs/config.yaml /app/config.yaml
EXPOSE 8090 8099
ENTRYPOINT ["/app/hookrelay", "-config", "/app/config.yaml"]
