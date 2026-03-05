package producer

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	defaultBatcherEnabled = false
	defaultBatcherSize    = 100
	defaultBatcherTimeout = 5 * time.Second
)

type batcher struct {
	enabled bool
	size    int
	timeout time.Duration
	metrics Metrics

	produceFn func(*kafka.Message)
	stopCh    chan struct{}
	wg        sync.WaitGroup

	mu      sync.Mutex
	timer   *time.Timer
	queue   []*kafka.Message
	ch      chan *kafka.Message
	flushCh chan struct{}
}

func newBatcher(opts ...BatcherOption) (*batcher, error) {

	config := &BatcherOptions{
		Enabled: defaultBatcherEnabled,
		Size:    defaultBatcherSize,
		Timeout: defaultBatcherTimeout,
	}

	for _, opt := range opts {
		opt(config)
	}

	if err := config.isValid(); err != nil {
		return nil, errors.Join(ErrInvalidBatcherOptions, err)
	}

	return &batcher{
		enabled: config.Enabled,

		size:    config.Size,
		timeout: config.Timeout,
		metrics: config.Metrics,

		produceFn: config.produceFn,
		stopCh:    make(chan struct{}),

		ch:      make(chan *kafka.Message, 2*config.Size),
		flushCh: make(chan struct{}, 1),
		queue:   make([]*kafka.Message, 0, config.Size),
	}, nil
}

func (b *batcher) Start(ctx context.Context) error {
	b.wg.Go(func() {
		for {
			select {
			case <-b.stopCh:
				return
			case msg := <-b.ch:
				if b.enabled {
					b.mu.Lock()
					b.queue = append(b.queue, msg)
					if len(b.queue) >= b.size {
						b.flushUnsafe()
					} else if b.timer == nil && b.enabled {
						b.timer = time.AfterFunc(b.timeout, b.Flush)
					}
					b.mu.Unlock()
				} else {
					b.produceFn(msg)
				}
			case <-b.flushCh:
				b.mu.Lock()
				b.flushUnsafe()
				b.mu.Unlock()
			}
		}
	})

	return nil
}

func (b *batcher) Stop(ctx context.Context) error {
	b.stopCh <- struct{}{}

	b.wg.Wait()

	b.mu.Lock()
	b.flushUnsafe()
	b.mu.Unlock()

	return nil
}

func (b *batcher) Collect(msg *kafka.Message) {
	select {
	case b.ch <- msg:
	default:
		b.produceFn(msg)
	}
}

func (b *batcher) Flush() {
	select {
	case b.flushCh <- struct{}{}:
	default:
	}
}

func (b *batcher) flushUnsafe() {
	if len(b.queue) == 0 {
		return
	}

	queue := b.queue
	b.queue = make([]*kafka.Message, 0, b.size)

	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}

	if b.metrics != nil {
		b.metrics.ObserveBatchSize(float64(len(queue)))
	}
	for _, msg := range queue {
		b.produceFn(msg)
	}
}
