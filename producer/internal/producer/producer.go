package producer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	defaultProducerSendSyncTimeout  = 5 * time.Second
	defaultProducerWaitTopicTimeout = 30 * time.Second
)

type producer struct {
	logger           *slog.Logger
	topic            string
	waitTopicTimeout time.Duration
	sendSyncTimeout  time.Duration
	metrics          Metrics
	batcher          *batcher
	deliveryHandler  *deliveryHandler
	partitionSize    atomic.Int32
	kafka            *kafka.Producer

	wg sync.WaitGroup
}

func NewProducer(opts ...ProducerOption) (*producer, error) {
	config := &ProducerOptions{
		logger:              slog.Default(),
		waitTopicTimeout:    defaultProducerWaitTopicTimeout,
		sendSyncTimeout:     defaultProducerSendSyncTimeout,
		batcherOpts:         make([]BatcherOption, 0, 3),
		deliveryHandlerOpts: make([]DeliveryHandlerOption, 0, 2),
		kafka: &kafka.ConfigMap{
			"acks":                         "all",
			"retries":                      0,
			"message.timeout.ms":           10_000,
			"queue.buffering.max.messages": 50_000,
			"queue.buffering.max.ms":       1,
			"compression.type":             "snappy",
		},
	}

	for _, opt := range opts {
		opt(config)
	}

	if err := config.isValid(); err != nil {
		return nil, errors.Join(ErrInvalidProducerOptions, err)
	}

	kafkaProducer, err := kafka.NewProducer(config.kafka)
	if err != nil {
		return nil, errors.Join(ErrFailedToCreateKafkaProducer, err)
	}

	producer := &producer{
		logger:           config.logger,
		topic:            config.topic,
		waitTopicTimeout: config.waitTopicTimeout,
		sendSyncTimeout:  config.sendSyncTimeout,
		metrics:          config.metrics,
		kafka:            kafkaProducer,
	}

	batcherOpts := make([]BatcherOption, 0, len(config.batcherOpts)+1)
	batcherOpts = append(batcherOpts, config.batcherOpts...)
	batcherOpts = append(batcherOpts, withBatcherKafkaProduceFn(producer.produce))

	batcher, err := newBatcher(batcherOpts...)
	if err != nil {
		return nil, errors.Join(ErrFailedToCreateBatcher, err)
	}
	producer.batcher = batcher

	deliveryHandlerOpts := make([]DeliveryHandlerOption, 0, len(config.deliveryHandlerOpts)+1)
	deliveryHandlerOpts = append(deliveryHandlerOpts, config.deliveryHandlerOpts...)
	deliveryHandlerOpts = append(deliveryHandlerOpts, withDeliveryHandlerKafkaProducer(kafkaProducer))

	deliveryHandler, err := newDeliveryHandler(deliveryHandlerOpts...)
	if err != nil {
		return nil, errors.Join(ErrFailedToCreateDeliveryHandler, err)
	}
	producer.deliveryHandler = deliveryHandler

	return producer, nil
}

func (p *producer) Start(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, p.waitTopicTimeout)
	defer cancel()

	if err := p.waitForTopic(ctx); err != nil {
		return errors.Join(ErrTopicIsUnavailable, err)
	}

	p.wg.Go(func() {
		p.batcher.Start(ctx)
	})

	p.wg.Go(func() {
		p.deliveryHandler.Start(ctx)
	})

	return nil
}

func (p *producer) Stop(ctx context.Context) error {
	p.batcher.Stop(ctx)
	p.deliveryHandler.Stop(ctx)

	p.wg.Wait()

	p.kafka.Flush(5000)
	p.kafka.Close()

	return nil
}

func (p *producer) SendSync(msg *kafka.Message) error {
	operation := func() (struct{}, error) {
		deliveryChan := make(chan kafka.Event, 1)
		defer close(deliveryChan)

		msg.Opaque = &meta{
			timestamp: time.Now(),
		}

		err := p.kafka.Produce(msg, deliveryChan)
		if err != nil {
			return struct{}{}, errors.Join(ErrFailedToProduceMessage, err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), p.sendSyncTimeout)
		defer cancel()

		select {
		case e := <-deliveryChan:
			switch ev := e.(type) {
			case *kafka.Message:
				if ev == msg {
					if ev.TopicPartition.Error != nil {
						return struct{}{}, ev.TopicPartition.Error
					}
					return struct{}{}, nil
				}
			}
		case <-ctx.Done():
			return struct{}{}, ErrSendSyncTimeout
		}
		return struct{}{}, ErrFailedSendSync
	}
	_, err := backoff.Retry(
		context.Background(), operation,
		backoff.WithBackOff(backoff.NewExponentialBackOff()),
		backoff.WithNotify(func(err error, d time.Duration) {
			p.logger.With(
				slog.Any("error", err),
				slog.Duration("duration", d),
				slog.Int("partition", int(msg.TopicPartition.Partition)),
				slog.String("key", string(msg.Key)),
			).Warn("retry send sync kafka message")
		}),
	)

	if p.metrics != nil {
		if err != nil {
			p.metrics.IncErrors()
		} else {
			p.metrics.IncSent()
		}
	}
	return err
}

func (p *producer) SendAsync(msg *kafka.Message) {
	msg.Opaque = &meta{
		timestamp: time.Now(),
	}
	p.batcher.Collect(msg)
}

func (p *producer) Flush() {
	p.batcher.Flush()
}

func (p *producer) PartitionsSize() int {
	return int(p.partitionSize.Load())
}

func (p *producer) IsReady(ctx context.Context) bool {
	return !p.kafka.IsClosed()
}

func (p *producer) produce(msg *kafka.Message) {
	operation := func() (struct{}, error) {
		err := p.kafka.Produce(msg, nil)
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, nil
	}
	_, err := backoff.Retry(
		context.Background(), operation,
		backoff.WithBackOff(backoff.NewExponentialBackOff()),
		backoff.WithNotify(func(err error, d time.Duration) {
			p.logger.With(
				slog.Any("error", err),
				slog.Duration("duration", d),
				slog.Int("partition", int(msg.TopicPartition.Partition)),
				slog.String("key", string(msg.Key)),
			).Warn("retry produce kafka message")
		}),
	)
	if p.metrics != nil {
		if err != nil {
			p.metrics.IncErrors()
		} else {
			p.metrics.IncSent()
		}
	}
}

func (p *producer) waitForTopic(ctx context.Context) error {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	attempt := 0
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("topic %s not available: %w", p.topic, ctx.Err())
		case <-ticker.C:
			attempt++
			metadata, err := p.kafka.GetMetadata(&p.topic, false, 5000)
			if err != nil {
				continue
			}

			topicMeta, ok := metadata.Topics[p.topic]
			if !ok {
				continue
			}

			if topicMeta.Error.Code() != kafka.ErrNoError {
				if topicMeta.Error.Code() == kafka.ErrLeaderNotAvailable {
					continue
				}
				return topicMeta.Error
			}

			p.partitionSize.Store(int32(len(topicMeta.Partitions)))
			return nil
		}
	}
}
