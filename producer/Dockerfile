FROM golang:1.25-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o producer ./cmd/main.go

FROM alpine:latest
RUN addgroup -g 1000 appgroup
RUN adduser -u 1000 -G appgroup -D appuser
COPY --from=builder /app/producer /producer
USER appuser
CMD ["/producer"]
