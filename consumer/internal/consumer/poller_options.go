package consumer

import (
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type PollerOptions struct {
	Logger  *slog.Logger
	Mode    PollMode
	Size    int
	Timeout time.Duration
	kafka   *kafka.Consumer
}

type PollerOption func(*PollerOptions)

func (o *PollerOptions) isValid() error {
	if !slices.Contains([]PollMode{BatchPollMode, TimeBasedPollMode, HybridPollMode}, o.Mode) {
		return ErrInvalidPollMode
	}

	if o.Size <= 1 {
		return errors.New("size is zero or negative")
	}

	if o.kafka == nil {
		return errors.New("kafka consumer is nil")
	}

	return nil
}

func WithPollerLogger(logger *slog.Logger) PollerOption {
	return func(o *PollerOptions) {
		o.Logger = logger
	}
}

func WithPollerMode(mode PollMode) PollerOption {
	return func(o *PollerOptions) {
		o.Mode = mode
	}
}

func WithPollerSize(size int) PollerOption {
	return func(o *PollerOptions) {
		o.Size = size
	}
}

func WithPollerTimeout(timeout time.Duration) PollerOption {
	return func(o *PollerOptions) {
		o.Timeout = timeout
	}
}

func withPollerKafkaConsumer(kafkaConsumer *kafka.Consumer) PollerOption {
	return func(o *PollerOptions) {
		o.kafka = kafkaConsumer
	}
}
