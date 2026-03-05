package chclient

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/cenkalti/backoff/v5"
)

const (
	defaultAddr     = "localhost:9000"
	defaultDatabase = "default"
	defaultUsername = "default"
	defaultPassword = ""
)

type client struct {
	logger *slog.Logger
	clickhouse.Conn
}

func New(opts ...ClickHouseClientOption) (*client, error) {
	config := &ClickHouseClientOptions{
		Logger:   slog.Default(),
		Addr:     strings.Split(defaultAddr, ","),
		Database: defaultDatabase,
		Username: defaultUsername,
		Password: defaultPassword,
	}

	for _, opt := range opts {
		opt(config)
	}

	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: config.Addr,
		Auth: clickhouse.Auth{
			Database: config.Database,
			Username: config.Username,
			Password: config.Password,
		},
		Settings: clickhouse.Settings{
			"async_insert":          0,
			"wait_for_async_insert": 0,
		},
		Compression: &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		},
		DialTimeout: 10 * time.Second,
	})
	if err != nil {
		return nil, errors.Join(ErrFailedToOpen, err)
	}

	return &client{
		logger: config.Logger,
		Conn:   conn,
	}, nil
}

func (c *client) Start(ctx context.Context) error {
	okCh, errCh := make(chan struct{}), make(chan error)

	go func() {
		operation := func() (struct{}, error) {
			err := c.Conn.Ping(ctx)
			if err != nil {
				return struct{}{}, err
			}
			return struct{}{}, nil
		}

		_, err := backoff.Retry(
			context.Background(), operation,
			backoff.WithBackOff(backoff.NewExponentialBackOff()),
			backoff.WithNotify(func(err error, d time.Duration) {
				c.logger.With(
					slog.Any("error", err),
					slog.Duration("duration", d),
				).Warn("retry ping clickhouse")
			}),
		)
		if err != nil {
			errCh <- err
			return
		}
		okCh <- struct{}{}
	}()

	select {
	case <-ctx.Done():
		return nil
	case err := <-errCh:
		return errors.Join(ErrFailedStart, err)
	case <-okCh:
		return nil
	}
}

func (c *client) Stop(ctx context.Context) error {
	okCh, errCh := make(chan struct{}), make(chan error)
	go func() {
		if err := c.Conn.Close(); err != nil {
			errCh <- err
			return
		}
		okCh <- struct{}{}
	}()

	select {
	case <-okCh:
		return nil
	case err := <-errCh:
		return err
	}
}

func (c *client) IsReady(ctx context.Context) bool {
	return c.Conn.Ping(ctx) == nil
}
