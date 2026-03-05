package app

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/BruhaBruh/consumer/internal/config"
	"github.com/BruhaBruh/consumer/internal/consumer"
	"github.com/BruhaBruh/consumer/internal/delivery"
	"github.com/BruhaBruh/consumer/internal/dlq"
	"github.com/BruhaBruh/consumer/internal/fiberserver"
	"github.com/BruhaBruh/consumer/internal/metrics"
	"github.com/BruhaBruh/consumer/internal/msgprocessor"
	"github.com/BruhaBruh/consumer/internal/storage"
	"github.com/BruhaBruh/consumer/pkg/chclient"
	"github.com/BruhaBruh/consumer/pkg/utils/app"
	"github.com/BruhaBruh/consumer/pkg/utils/lifecycle"
	"github.com/prometheus/client_golang/prometheus"
)

type App struct {
	cfg    *config.Config
	logger *slog.Logger
	cmps   []cmp
}

type cmp struct {
	Service lifecycle.Lifecycle
	Name    string
}

var _ app.App = (*App)(nil)

func New(cfg *config.Config, logger *slog.Logger) *App {
	return &App{
		cfg:    cfg,
		logger: logger,
	}
}

func (a *App) Start(ctx context.Context) error {
	appMetrics := metrics.New(prometheus.DefaultRegisterer)

	ch, err := chclient.New(
		chclient.WithLogger(a.logger),
		chclient.WithAddr(a.cfg.ClickHouse.Addr...),
		chclient.WithDatabase(a.cfg.ClickHouse.Database),
		chclient.WithUsername(a.cfg.ClickHouse.Username),
		chclient.WithPassword(a.cfg.ClickHouse.Password),
	)
	if err != nil {
		a.logger.With(
			slog.Any("error", err),
		).Error("failed to create clickhouse client")
		os.Exit(1)
	}

	kafkaConsumer, err := consumer.NewConsumer(
		consumer.WithConsumerLogger(a.logger),
		consumer.WithConsumerTopic(a.cfg.Kafka.Topic),
		consumer.WithConsumerKafkaBrokers(a.cfg.Kafka.Brokers...),
		consumer.WithConsumerKafkaGroupID(a.cfg.Kafka.GroupID),
		consumer.WithConsumerPollerOpts(
			consumer.WithPollerMode(consumer.PollMode(a.cfg.Poll.Mode)),
			consumer.WithPollerSize(a.cfg.Poll.BatchSize),
			consumer.WithPollerTimeout(time.Duration(a.cfg.Poll.TimeoutMs)*time.Millisecond),
		),
	)
	if err != nil {
		a.logger.With(
			slog.Any("error", err),
		).Error("failed to create kafka consumer")
		os.Exit(1)
	}

	eventStorage := storage.NewEventStorage(&ch.Conn)

	deadLetterQueue := dlq.NewDLQ(a.logger, eventStorage)

	processor := msgprocessor.New(
		a.logger,
		kafkaConsumer,
		eventStorage,
		deadLetterQueue,
		appMetrics,
	)

	handler := delivery.NewHandler(ch, kafkaConsumer)
	fiberServer := fiberserver.New(a.cfg.Port, a.logger, handler)

	a.cmps = append(
		a.cmps,
		cmp{ch, fmt.Sprintf("ClickHouse client (addrs: %s)", strings.Join(a.cfg.ClickHouse.Addr, ", "))},
		cmp{kafkaConsumer, fmt.Sprintf("Kafka consumer (brokers: %s)", strings.Join(a.cfg.Kafka.Brokers, ", "))},
		cmp{processor, "Message Processor"},
		cmp{fiberServer, fmt.Sprintf("HTTP server (address: 0.0.0.0:%d)", a.cfg.Port)},
	)

	okCh, errCh := make(chan struct{}), make(chan error)

	go func() {
		for _, c := range a.cmps {
			if err := c.Service.Start(ctx); err != nil {
				a.logger.With(
					slog.Any("error", err),
					slog.String("service", c.Name),
				).Error("fail to start service")
				errCh <- err
				return
			}

			a.logger.With(slog.String("service", c.Name)).Info("service started")
		}
		okCh <- struct{}{}
	}()

	select {
	case <-ctx.Done():
		return nil
	case err = <-errCh:
		return err
	case <-okCh:
		a.logger.Info("application started")
		return nil
	}
}

func (a *App) Stop(ctx context.Context) error {
	a.logger.Info("shutting down application")

	okCh, errCh := make(chan struct{}), make(chan error)

	go func() {
		for i := len(a.cmps) - 1; i >= 0; i-- {
			c := a.cmps[i]
			a.logger.With(slog.String("service", c.Name)).Info("stopping service")

			if err := c.Service.Stop(ctx); err != nil {
				a.logger.With(
					slog.Any("error", err),
					slog.String("service", c.Name),
				).Error("fail to stop service")
				errCh <- err
				return
			}
		}

		okCh <- struct{}{}
	}()

	select {
	case <-ctx.Done():
		return nil
	case err := <-errCh:
		return err
	case <-okCh:
		a.logger.Info("application stopped")
		return nil
	}
}

func (a *App) GetStartTimeout() time.Duration {
	return 15 * time.Second
}

func (a *App) GetStopTimeout() time.Duration {
	return 30 * time.Second
}
