package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/BruhaBruh/consumer/internal/model"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	defaultConsumerWaitTopicTimeout = 30 * time.Second
)

type consumer struct {
	logger           *slog.Logger
	topic            string
	waitTopicTimeout time.Duration
	poller           *poller
	kafka            *kafka.Consumer
	closed           atomic.Bool
}

func NewConsumer(opts ...ConsumerOption) (*consumer, error) {
	config := &ConsumerOptions{
		Logger:           slog.Default(),
		WaitTopicTimeout: defaultConsumerWaitTopicTimeout,
		PollerOptions:    make([]PollerOption, 0, 5),
		Kafka: &kafka.ConfigMap{
			"auto.offset.reset":  "earliest",
			"enable.auto.commit": false,
			"session.timeout.ms": 30000,
		},
	}

	for _, opt := range opts {
		opt(config)
	}

	if err := config.isValid(); err != nil {
		return nil, errors.Join(ErrInvalidConsumerOptions, err)
	}

	kafkaConsumer, err := kafka.NewConsumer(config.Kafka)
	if err != nil {
		return nil, errors.Join(ErrFailedToCreateKafkaConsumer, err)
	}

	consumer := &consumer{
		logger:           config.Logger,
		topic:            config.Topic,
		waitTopicTimeout: config.WaitTopicTimeout,
		kafka:            kafkaConsumer,
	}

	pollerOpts := make([]PollerOption, 0, len(config.PollerOptions)+1)
	pollerOpts = append(pollerOpts, config.PollerOptions...)
	pollerOpts = append(pollerOpts, withPollerKafkaConsumer(kafkaConsumer))

	poller, err := newPoller(pollerOpts...)
	if err != nil {
		return nil, errors.Join(ErrFailedToCreatePoller, err)
	}
	consumer.poller = poller

	return consumer, nil
}

func (c *consumer) Start(ctx context.Context) error {
	timeoutCtx, timeoutCtxCancel := context.WithTimeout(ctx, c.waitTopicTimeout)
	defer timeoutCtxCancel()

	if err := c.waitForTopic(timeoutCtx); err != nil {
		return errors.Join(ErrTopicIsUnavailable, err)
	}

	err := c.kafka.Subscribe(c.topic, func(cm *kafka.Consumer, e kafka.Event) error {
		return nil
	})
	if err != nil {
		return errors.Join(ErrFailedToSubscribeToTopic, err)
	}

	err = c.poller.Start(ctx)
	if err != nil {
		return err
	}

	c.closed.Store(false)

	return nil
}

func (c *consumer) Stop(ctx context.Context) error {
	err := c.poller.Stop(ctx)
	if err != nil {
		c.closed.Store(true)
		return err
	}

	err = c.kafka.Close()
	if err != nil {
		c.closed.Store(true)
		return err
	}

	c.closed.Store(true)

	return nil
}

func (c *consumer) Poll() ([]model.RawMessage, error) {
	return c.poller.Poll()
}

func (c *consumer) CommitOffsets(offsets map[kafka.TopicPartition]kafka.Offset) error {
	if c.closed.Load() {
		return ErrConsumerClosed
	}

	topicPartitions := make([]kafka.TopicPartition, 0, len(offsets))
	for tp, offset := range offsets {
		topicPartitions = append(topicPartitions, kafka.TopicPartition{
			Topic:     tp.Topic,
			Partition: tp.Partition,
			Offset:    offset,
		})
	}

	_, err := c.kafka.CommitOffsets(topicPartitions)
	if err != nil {
		return errors.Join(ErrFailedToCommitOffsets, err)
	}

	return nil
}

func (c *consumer) IsReady(ctx context.Context) bool {
	return !c.kafka.IsClosed()
}

func (c *consumer) waitForTopic(ctx context.Context) error {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	attempt := 0
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("topic %s not available: %w", c.topic, ctx.Err())
		case <-ticker.C:
			attempt++
			metadata, err := c.kafka.GetMetadata(&c.topic, false, 5000)
			if err != nil {
				continue
			}

			topicMeta, ok := metadata.Topics[c.topic]
			if !ok {
				continue
			}

			if topicMeta.Error.Code() != kafka.ErrNoError {
				if topicMeta.Error.Code() == kafka.ErrLeaderNotAvailable {
					continue
				}
				return topicMeta.Error
			}

			return nil
		}
	}
}
