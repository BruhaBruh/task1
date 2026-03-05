package producer

import (
	"errors"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type BatcherOptions struct {
	Enabled bool
	Size    int
	Timeout time.Duration
	Metrics Metrics

	produceFn func(*kafka.Message)
}

type BatcherOption func(*BatcherOptions)

func (o *BatcherOptions) isValid() error {
	if o.produceFn == nil {
		return errors.New("kafka produce function is nil")
	}

	return nil
}

func WithBatcherEnabled(value ...bool) BatcherOption {
	enabled := true
	if len(value) != 0 {
		enabled = value[0]
	}
	return func(o *BatcherOptions) {
		o.Enabled = enabled
	}
}

func WithBatcherSize(size int) BatcherOption {
	return func(o *BatcherOptions) {
		o.Size = size
	}
}

func WithBatcherTimeout(timeout time.Duration) BatcherOption {
	return func(o *BatcherOptions) {
		o.Timeout = timeout
	}
}

func WithBatcherMetrics(metrics Metrics) BatcherOption {
	return func(o *BatcherOptions) {
		o.Metrics = metrics
	}
}

func withBatcherKafkaProduceFn(fn func(msg *kafka.Message)) BatcherOption {
	return func(o *BatcherOptions) {
		o.produceFn = fn
	}
}
