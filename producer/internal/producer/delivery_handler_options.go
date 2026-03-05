package producer

import (
	"errors"
	"log/slog"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type DeliveryHandlerOptions struct {
	Logger  *slog.Logger
	Metrics Metrics

	kafka *kafka.Producer
}

type DeliveryHandlerOption func(*DeliveryHandlerOptions)

func (o *DeliveryHandlerOptions) isValid() error {
	if o.kafka == nil {
		return errors.New("kafka producer is nil")
	}

	return nil
}

func WithDeliveryHandlerLogger(logger *slog.Logger) DeliveryHandlerOption {
	return func(o *DeliveryHandlerOptions) {
		o.Logger = logger
	}
}
func WithDeliveryHandlerMetrics(metrics Metrics) DeliveryHandlerOption {
	return func(o *DeliveryHandlerOptions) {
		o.Metrics = metrics
	}
}

func withDeliveryHandlerKafkaProducer(producer *kafka.Producer) DeliveryHandlerOption {
	return func(o *DeliveryHandlerOptions) {
		o.kafka = producer
	}
}
