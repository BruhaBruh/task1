package fiberserver

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/BruhaBruh/producer/internal/delivery"
	"github.com/BruhaBruh/producer/internal/fiberserver/middleware"
	"github.com/BruhaBruh/producer/pkg/utils/validation"
	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/cors"
	"github.com/gofiber/fiber/v3/middleware/limiter"
	recoverer "github.com/gofiber/fiber/v3/middleware/recover"
	"github.com/gofiber/fiber/v3/middleware/requestid"
)

type FiberServer struct {
	port    uint16
	handler *delivery.Handler
	logger  *slog.Logger
	fiber   *fiber.App
}

func New(
	port uint16,
	logger *slog.Logger,
	handler *delivery.Handler,
) *FiberServer {
	return &FiberServer{
		port:    port,
		handler: handler,
		logger:  logger,
		fiber: fiber.New(fiber.Config{
			ProxyHeader: fiber.HeaderXForwardedFor,
		}),
	}
}

func (s *FiberServer) Start(_ context.Context) error {
	s.fiber.Use(recoverer.New())
	s.fiber.Use(cors.New(cors.Config{
		AllowOrigins: []string{"*"},
		AllowHeaders: []string{"Origin", "Content-Type", "Accept"},
	}))
	s.fiber.Use(requestid.New())
	s.fiber.Use(limiter.New(limiter.Config{
		Max:        100,
		Expiration: 1 * time.Minute,
	}))
	s.fiber.Use(middleware.Logging(s.logger, "/favicon.ico", "/metrics", "/health"))
	s.fiber.Use(middleware.Validation(
		validation.WithJSONFieldNames(),
		validation.WithLocale(validation.EnglishLocale),
	))
	s.bind()

	go func() {
		err := s.fiber.Listen(
			fmt.Sprintf("0.0.0.0:%d", s.port),
			fiber.ListenConfig{
				DisableStartupMessage: true,
			},
		)
		if err != nil {
			s.logger.With(slog.Any("error", err)).Error("fail start http server")
			os.Exit(1)
		}
	}()

	return nil
}

func (s *FiberServer) Stop(ctx context.Context) error {
	okCh, errCh := make(chan struct{}), make(chan error)
	go func() {
		if err := s.fiber.ShutdownWithContext(ctx); err != nil {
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

func (s *FiberServer) bind() {
	delivery.MapMetricsRoute(s.fiber, s.handler)
	delivery.MapHealthRoute(s.fiber.Group("/health"), s.handler)
	delivery.MapApiV1Routes(s.fiber.Group("/api/v1"), s.handler)
}
