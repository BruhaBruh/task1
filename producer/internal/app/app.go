package app

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/BruhaBruh/producer/internal/config"
	"github.com/BruhaBruh/producer/internal/delivery"
	"github.com/BruhaBruh/producer/internal/eventproducer"
	"github.com/BruhaBruh/producer/internal/fiberserver"
	"github.com/BruhaBruh/producer/internal/generator"
	"github.com/BruhaBruh/producer/internal/metrics"
	"github.com/BruhaBruh/producer/internal/producer"
	"github.com/BruhaBruh/producer/internal/strategy"
	"github.com/BruhaBruh/producer/pkg/utils/app"
	"github.com/BruhaBruh/producer/pkg/utils/lifecycle"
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
	eventGenerator := generator.New(&a.cfg.Generator)

	if a.cfg.ServiceName != "" {
		prometheus.DefaultRegisterer = prometheus.WrapRegistererWith(
			prometheus.Labels{"service": a.cfg.ServiceName},
			prometheus.DefaultRegisterer,
		)
	}

	appMetrics := metrics.New(prometheus.DefaultRegisterer)

	partitionStrategy, err := strategy.NewPartitionStrategy(strategy.PartitionStrategyType(a.cfg.PartitionStrategy))
	if err != nil {
		a.logger.With(
			slog.Any("error", err),
		).Error("failed to create partition strategy")
		os.Exit(1)
	}

	kafkaProducer, err := producer.NewProducer(
		producer.WithProducerLogger(a.logger),
		producer.WithProducerTopic(a.cfg.Kafka.Topic),
		producer.WithProducerKafkaBrokers(a.cfg.Kafka.Brokers...),
		producer.WithProducerMetrics(appMetrics),
		producer.WithProducerBatcherOpts(
			producer.WithBatcherEnabled(a.cfg.Batch.Enabled),
			producer.WithBatcherSize(a.cfg.Batch.Size),
			producer.WithBatcherTimeout(time.Duration(a.cfg.Batch.TimeoutMs)*time.Millisecond),
		),
	)
	if err != nil {
		a.logger.With(
			slog.Any("error", err),
		).Error("failed to create kafka producer")
		os.Exit(1)
	}

	eventProducer := eventproducer.New(a.cfg, a.logger, appMetrics, eventGenerator, partitionStrategy, kafkaProducer)

	handler := delivery.NewHandler(eventGenerator, kafkaProducer)
	fiberServer := fiberserver.New(a.cfg.Port, a.logger, handler)

	a.cmps = append(
		a.cmps,
		cmp{kafkaProducer, fmt.Sprintf("Kafka producer (brokers: %s)", strings.Join(a.cfg.Kafka.Brokers, ", "))},
		cmp{eventProducer, "Event Producer"},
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
