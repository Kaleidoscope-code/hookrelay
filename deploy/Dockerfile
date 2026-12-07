FROM golang:1.26-alpine AS builder
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/hookrelay ./cmd/hookrelay \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mock-receiver ./cmd/mock-receiver

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=builder /out/hookrelay /app/hookrelay
COPY --from=builder /out/mock-receiver /app/mock-receiver
COPY configs/config.yaml /app/config.yaml
EXPOSE 8090 8099
ENTRYPOINT ["/app/hookrelay", "-config", "/app/config.yaml"]
