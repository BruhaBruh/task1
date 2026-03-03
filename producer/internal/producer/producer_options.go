package producer

import (
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type ProducerOptions struct {
	logger              *slog.Logger
	topic               string
	waitTopicTimeout    time.Duration
	sendSyncTimeout     time.Duration
	metrics             Metrics
	batcherOpts         []BatcherOption
	deliveryHandlerOpts []DeliveryHandlerOption
	kafka               *kafka.ConfigMap
}

type ProducerOption func(*ProducerOptions)

func (o *ProducerOptions) isValid() error {
	if o.topic == "" {
		return errors.New("invalid topic")
	}

	if o.kafka == nil {
		return errors.New("kafka config is nil")
	}

	rawBrokers, err := o.kafka.Get("bootstrap.servers", "")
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
		o.logger = logger
		WithProducerDeliveryHandlerOpts(WithDeliveryHandlerLogger(logger))(o)
	}
}

func WithProducerTopic(topic string) ProducerOption {
	return func(o *ProducerOptions) {
		o.topic = topic
	}
}

func WithProducerWaitTopicTimeout(value time.Duration) ProducerOption {
	return func(o *ProducerOptions) {
		o.waitTopicTimeout = value
	}
}

func WithProducerSendSyncTimeout(value time.Duration) ProducerOption {
	return func(o *ProducerOptions) {
		o.sendSyncTimeout = value
	}
}

func WithProducerMetrics(metrics Metrics) ProducerOption {
	return func(o *ProducerOptions) {
		o.metrics = metrics
		WithProducerBatcherOpts(WithBatcherMetrics(metrics))(o)
		WithProducerDeliveryHandlerOpts(WithDeliveryHandlerMetrics(metrics))(o)
	}
}

func WithProducerBatcherOpts(opts ...BatcherOption) ProducerOption {
	return func(o *ProducerOptions) {
		o.batcherOpts = append(o.batcherOpts, opts...)
	}
}

func WithProducerDeliveryHandlerOpts(opts ...DeliveryHandlerOption) ProducerOption {
	return func(o *ProducerOptions) {
		o.deliveryHandlerOpts = append(o.deliveryHandlerOpts, opts...)
	}
}

func WithProducerKafkaConfigMap(config *kafka.ConfigMap) ProducerOption {
	return func(o *ProducerOptions) {
		o.kafka = config
	}
}

func WithProducerKafkaConfigMapFn(fn func(*kafka.ConfigMap) *kafka.ConfigMap) ProducerOption {
	return func(o *ProducerOptions) {
		o.kafka = fn(o.kafka)
	}
}

func WithProducerKafkaBrokers(brokers ...string) ProducerOption {
	return WithProducerKafkaConfigMapFn(func(cm *kafka.ConfigMap) *kafka.ConfigMap {
		cm.SetKey("bootstrap.servers", strings.Join(brokers, ","))
		return cm
	})
}
