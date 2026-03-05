package dlq

import (
	"context"
	"log/slog"
	"time"

	"github.com/BruhaBruh/consumer/internal/model"
	"github.com/cenkalti/backoff/v5"
)

type dlq struct {
	logger  *slog.Logger
	storage EventStorage
}

func NewDLQ(
	logger *slog.Logger,
	storage EventStorage,
) *dlq {
	return &dlq{
		logger:  logger,
		storage: storage,
	}
}

func (d *dlq) SendToDLQ(ctx context.Context, pageView *model.PageView) error {
	return d.storage.InsertPageView(ctx, pageView)
}

func (d *dlq) SendToDLQWithRetry(ctx context.Context, pageView *model.PageView) error {
	operation := func() (struct{}, error) {
		err := d.SendToDLQ(ctx, pageView)
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, nil
	}

	_, err := backoff.Retry(
		context.Background(), operation,
		backoff.WithBackOff(backoff.NewExponentialBackOff()),
		backoff.WithNotify(func(err error, dur time.Duration) {
			d.logger.With(
				slog.Any("error", err),
				slog.Duration("duration", dur),
			).Warn("retry send to dlq")
		}),
	)

	return err
}
