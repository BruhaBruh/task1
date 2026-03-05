package producer

import (
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type ProducerOptions struct {
	Logger              *slog.Logger
	Topic               string
	WaitTopicTimeout    time.Duration
	SendSyncTimeout     time.Duration
	Metrics             Metrics
	BatcherOpts         []BatcherOption
	DeliveryHandlerOpts []DeliveryHandlerOption
	Kafka               *kafka.ConfigMap
}

type ProducerOption func(*ProducerOptions)

func (o *ProducerOptions) isValid() error {
	if o.Topic == "" {
		return errors.New("invalid topic")
	}

	if o.Kafka == nil {
		return errors.New("kafka config is nil")
	}

	rawBrokers, err := o.Kafka.Get("bootstrap.servers", "")
	if err != nil {
		return errors.New("brokers is not set")
	}
	brokers, ok := rawBrokers.(string)
	if !ok {
		return errors.New("brokers is not string")
	}
	if brokers == "" {
		return errors.New("brokers is empty")
	}

	return nil
}

func WithProducerLogger(logger *slog.Logger) ProducerOption {
	return func(o *ProducerOptions) {
		o.Logger = logger
		WithProducerDeliveryHandlerOpts(WithDeliveryHandlerLogger(logger))(o)
	}
}

func WithProducerTopic(topic string) ProducerOption {
	return func(o *ProducerOptions) {
		o.Topic = topic
	}
}

func WithProducerWaitTopicTimeout(value time.Duration) ProducerOption {
	return func(o *ProducerOptions) {
		o.WaitTopicTimeout = value
	}
}

func WithProducerSendSyncTimeout(value time.Duration) ProducerOption {
	return func(o *ProducerOptions) {
		o.SendSyncTimeout = value
	}
}

func WithProducerMetrics(metrics Metrics) ProducerOption {
	return func(o *ProducerOptions) {
		o.Metrics = metrics
		WithProducerBatcherOpts(WithBatcherMetrics(metrics))(o)
		WithProducerDeliveryHandlerOpts(WithDeliveryHandlerMetrics(metrics))(o)
	}
}

func WithProducerBatcherOpts(opts ...BatcherOption) ProducerOption {
	return func(o *ProducerOptions) {
		o.BatcherOpts = append(o.BatcherOpts, opts...)
	}
}

func WithProducerDeliveryHandlerOpts(opts ...DeliveryHandlerOption) ProducerOption {
	return func(o *ProducerOptions) {
		o.DeliveryHandlerOpts = append(o.DeliveryHandlerOpts, opts...)
	}
}

func WithProducerKafkaConfigMap(config *kafka.ConfigMap) ProducerOption {
	return func(o *ProducerOptions) {
		o.Kafka = config
	}
}

func WithProducerKafkaConfigMapFn(fn func(*kafka.ConfigMap) *kafka.ConfigMap) ProducerOption {
	return func(o *ProducerOptions) {
		o.Kafka = fn(o.Kafka)
	}
}

func WithProducerKafkaBrokers(brokers ...string) ProducerOption {
	return WithProducerKafkaConfigMapFn(func(cm *kafka.ConfigMap) *kafka.ConfigMap {
		cm.SetKey("bootstrap.servers", strings.Join(brokers, ","))
		return cm
	})
}
