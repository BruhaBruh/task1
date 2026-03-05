package consumer

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/BruhaBruh/consumer/internal/model"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	defaultPollerPollMode = HybridPollMode
	defaultPollerSize     = 500
)

type poller struct {
	logger  *slog.Logger
	mode    PollMode
	size    int
	timeout time.Duration

	kafka *kafka.Consumer

	closed atomic.Bool
}

func newPoller(opts ...PollerOption) (*poller, error) {
	config := &PollerOptions{
		Logger:  slog.Default(),
		Mode:    defaultPollerPollMode,
		Size:    defaultPollerSize,
		Timeout: 5 * time.Second,
	}

	for _, opt := range opts {
		opt(config)
	}

	if err := config.isValid(); err != nil {
		return nil, errors.Join(ErrInvalidPollerOptions, err)
	}

	return &poller{
		logger:  config.Logger,
		mode:    config.Mode,
		size:    config.Size,
		timeout: config.Timeout,

		kafka: config.kafka,
	}, nil
}

func (p *poller) Start(ctx context.Context) error {
	p.closed.Store(false)

	return nil
}

func (p *poller) Stop(ctx context.Context) error {
	p.closed.Store(true)

	return nil
}

func (p *poller) Poll() ([]model.RawMessage, error) {
	if p.closed.Load() {
		return nil, ErrConsumerClosed
	}
	switch p.mode {
	case BatchPollMode:
		return p.batchPoll()
	case TimeBasedPollMode:
		return p.timeBasedPoll()
	case HybridPollMode:
		return p.hybridPoll()
	default:
		return nil, ErrInvalidPollMode
	}
}

func (p *poller) batchPoll() ([]model.RawMessage, error) {
	messages := make([]model.RawMessage, 0, p.size)

	for len(messages) < p.size {
		ev := p.kafka.Poll(100)
		if ev == nil {
			continue
		}

		msg, err := p.handleEvent(ev)
		if err != nil {
			p.logger.With(slog.Any("error", err)).Warn("failed to handle event")
			continue
		}
		if msg != nil {
			messages = append(messages, *msg)
		}
	}

	return messages, nil
}

func (p *poller) timeBasedPoll() ([]model.RawMessage, error) {
	messages := make([]model.RawMessage, 0, p.size)
	ctx, cancel := context.WithTimeout(context.Background(), p.timeout)
	defer cancel()

	for {
		select {
		case <-ctx.Done():
			return messages, nil
		default:
		}

		ev := p.kafka.Poll(100)
		if ev == nil {
			continue
		}

		msg, err := p.handleEvent(ev)
		if err != nil {
			p.logger.With(slog.Any("error", err)).Warn("failed to handle event")
			continue
		}
		if msg != nil {
			messages = append(messages, *msg)
		}
	}
}

func (p *poller) hybridPoll() ([]model.RawMessage, error) {
	messages := make([]model.RawMessage, 0, p.size)
	ctx, cancel := context.WithTimeout(context.Background(), p.timeout)
	defer cancel()

	for {
		select {
		case <-ctx.Done():
			return messages, nil
		default:
		}

		if len(messages) >= p.size {
			return messages, nil
		}

		ev := p.kafka.Poll(100)
		if ev == nil {
			continue
		}

		msg, err := p.handleEvent(ev)
		if err != nil {
			p.logger.With(slog.Any("error", err)).Warn("failed to handle event")
			continue
		}
		if msg != nil {
			messages = append(messages, *msg)
		}
	}
}

func (p *poller) handleEvent(ev kafka.Event) (*model.RawMessage, error) {
	switch e := ev.(type) {
	case *kafka.Message:
		return &model.RawMessage{
			Key:            e.Key,
			Value:          e.Value,
			TopicPartition: e.TopicPartition,
			Timestamp:      e.Timestamp,
		}, nil
	case kafka.Error:
		p.logger.With(slog.Any("error", e)).Warn("kafka error")
		if e.Code() == kafka.ErrAllBrokersDown {
			return nil, nil
		}
	}
	return nil, ErrInvalidEventType
}
