FROM golang:1.25-alpine AS builder

RUN apk add --no-cache git ca-certificates tzdata \
    build-base librdkafka-dev pkgconf

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=1 GOOS=linux go build \
    -ldflags="-w -s" \
    -trimpath \
    -tags musl \
    -o /app/bin/producer \
    ./cmd

FROM alpine:3.19

RUN apk add --no-cache ca-certificates tzdata librdkafka && \
    addgroup -S app && adduser -S app -G app

COPY --from=builder /app/bin/producer /usr/local/bin/producer

USER app
EXPOSE 8080

ENTRYPOINT ["producer"]
