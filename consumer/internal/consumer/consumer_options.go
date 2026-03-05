package consumer

import (
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type ConsumerOptions struct {
	Logger           *slog.Logger
	Topic            string
	WaitTopicTimeout time.Duration
	PollerOptions    []PollerOption
	Kafka            *kafka.ConfigMap
}

type ConsumerOption func(*ConsumerOptions)

func (o *ConsumerOptions) isValid() error {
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

	rawGroupID, err := o.Kafka.Get("group.id", "")
	if err != nil {
		return errors.New("group id is not set")
	}
	groupID, ok := rawGroupID.(string)
	if !ok {
		return errors.New("group id is not string")
	}
	if groupID == "" {
		return errors.New("group id is empty")
	}

	return nil
}

func WithConsumerLogger(logger *slog.Logger) ConsumerOption {
	return func(o *ConsumerOptions) {
		o.Logger = logger
		WithConsumerPollerOpts(WithPollerLogger(logger))
	}
}

func WithConsumerTopic(topic string) ConsumerOption {
	return func(o *ConsumerOptions) {
		o.Topic = topic
	}
}

func WithConsumerWaitTopicTimeout(value time.Duration) ConsumerOption {
	return func(o *ConsumerOptions) {
		o.WaitTopicTimeout = value
	}
}

func WithConsumerPollerOpts(opts ...PollerOption) ConsumerOption {
	return func(o *ConsumerOptions) {
		o.PollerOptions = append(o.PollerOptions, opts...)
	}
}

func WithConsumerKafkaConfigMap(config *kafka.ConfigMap) ConsumerOption {
	return func(o *ConsumerOptions) {
		o.Kafka = config
	}
}

func WithConsumerKafkaConfigMapFn(fn func(*kafka.ConfigMap) *kafka.ConfigMap) ConsumerOption {
	return func(o *ConsumerOptions) {
		o.Kafka = fn(o.Kafka)
	}
}

func WithConsumerKafkaBrokers(brokers ...string) ConsumerOption {
	return WithConsumerKafkaConfigMapFn(func(cm *kafka.ConfigMap) *kafka.ConfigMap {
		cm.SetKey("bootstrap.servers", strings.Join(brokers, ","))
		return cm
	})
}

func WithConsumerKafkaGroupID(groupID string) ConsumerOption {
	return WithConsumerKafkaConfigMapFn(func(cm *kafka.ConfigMap) *kafka.ConfigMap {
		cm.SetKey("group.id", groupID)
		return cm
	})
}
