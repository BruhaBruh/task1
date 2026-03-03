package producer

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type deliveryHandler struct {
	logger  *slog.Logger
	metrics Metrics

	kafka  *kafka.Producer
	stopCh chan struct{}
	wg     sync.WaitGroup
}

func newDeliveryHandler(opts ...DeliveryHandlerOption) (*deliveryHandler, error) {
	config := &DeliveryHandlerOptions{
		logger: slog.Default(),
	}

	for _, opt := range opts {
		opt(config)
	}

	if err := config.isValid(); err != nil {
		return nil, errors.Join(ErrInvalidDeliveryHandlerOptions, err)
	}

	return &deliveryHandler{
		logger:  config.logger,
		metrics: config.metrics,

		kafka:  config.kafka,
		stopCh: make(chan struct{}),
	}, nil
}

func (h *deliveryHandler) Start(ctx context.Context) error {
	h.wg.Go(func() {
		for {
			select {
			case <-h.stopCh:
				return
			case e := <-h.kafka.Events():
				switch ev := e.(type) {
				case *kafka.Message:
					if ev.TopicPartition.Error != nil {
						if h.metrics != nil {
							h.metrics.IncErrors()
						}
						h.logger.With(
							slog.Any("error", ev.TopicPartition.Error),
							slog.Int("partition", int(ev.TopicPartition.Partition)),
						).Error("delivery error")
					} else if meta, ok := ev.Opaque.(*meta); ok && h.metrics != nil {
						latency := time.Since(meta.timestamp).Milliseconds()
						h.metrics.ObserveLatency(float64(latency) / 1000)
					}
				case kafka.Error:
					if h.metrics != nil {
						h.metrics.IncErrors()
					}
					h.logger.With(slog.String("error", ev.Error())).Error("kafka error")
				}
			}
		}
	})

	return nil
}

func (h *deliveryHandler) Stop(ctx context.Context) error {
	h.stopCh <- struct{}{}

	h.wg.Wait()

	return nil
}
