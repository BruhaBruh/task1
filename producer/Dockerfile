# Use Debian-based image for glibc compatibility with confluent-kafka-go
FROM golang:1.25-bookworm AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

# CGO must be enabled for confluent-kafka-go
RUN CGO_ENABLED=1 go build -o /app/producer ./cmd

# Use slim Debian for runtime (smaller than full Debian)
FROM debian:bookworm-slim

WORKDIR /app

# Create non-root user for security
RUN useradd --create-home --shell /bin/bash appuser

COPY --from=builder /app/producer /app/producer

# Install librdkafka runtime dependencies
RUN apt-get update && apt-get install -y --no-install-recommends librdkafka1 && rm -rf /var/lib/apt/lists/*

# Change ownership and switch to non-root user
RUN chown appuser:appuser /app/producer
USER appuser

EXPOSE 3000

CMD ["/app/producer"]
