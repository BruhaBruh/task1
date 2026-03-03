package eventproducer

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/BruhaBruh/producer/internal/config"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type eventproducer struct {
	logger        *slog.Logger
	metrics       Metrics
	generator     Generator
	topic         string
	strategy      PartitionStrategy
	kafkaProducer KafkaProducer

	stopCh chan struct{}
	wg     sync.WaitGroup
}

func New(
	cfg *config.Config,
	logger *slog.Logger,
	metrics Metrics,
	generator Generator,
	strategy PartitionStrategy,
	kafkaProducer KafkaProducer,
) *eventproducer {
	return &eventproducer{
		logger:        logger,
		metrics:       metrics,
		generator:     generator,
		topic:         cfg.Kafka.Topic,
		strategy:      strategy,
		kafkaProducer: kafkaProducer,

		stopCh: make(chan struct{}),
	}
}

func (p *eventproducer) Start(ctx context.Context) error {
	p.wg.Go(func() {
		for {
			select {
			case <-p.stopCh:
				return
			default:
				p.generateAndSend()
				time.Sleep(p.generator.Delay())
			}
		}
	})
	return nil
}

func (p *eventproducer) Stop(ctx context.Context) error {
	p.stopCh <- struct{}{}
	p.wg.Wait()
	return nil
}

func (p *eventproducer) generateAndSend() {
	if p.generator.ShouldGenerateError() {
		p.sendError()
	} else {
		p.sendEvent()
	}
}

func (p *eventproducer) sendEvent() {
	event, err := p.generator.Generate()
	if err != nil {
		p.metrics.IncErrors()
		return
	}

	data, err := json.Marshal(event)
	if err != nil {
		p.metrics.IncErrors()
		return
	}

	key := []byte(event.PageID)

	isDuplicate := p.generator.ShouldGenerateDuplicate()

	msg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &p.topic,
			Partition: p.strategy.GetPartition(key, p.kafkaProducer.PartitionsSize()),
		},
		Key:   key,
		Value: data,
	}

	p.kafkaProducer.SendAsync(msg)
	if isDuplicate {
		p.metrics.IncDuplicates()
		p.kafkaProducer.SendAsync(msg)
	}
}

func (p *eventproducer) sendError() {
	data, err := p.generator.GenerateError()
	if err != nil {
		p.metrics.IncErrors()
		return
	}

	isDuplicate := p.generator.ShouldGenerateDuplicate()

	msg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &p.topic,
			Partition: kafka.PartitionAny,
		},
		Key:   []byte("error"),
		Value: data,
	}

	p.kafkaProducer.SendAsync(msg)
	if isDuplicate {
		p.metrics.IncDuplicates()
		p.kafkaProducer.SendAsync(msg)
	}
}
