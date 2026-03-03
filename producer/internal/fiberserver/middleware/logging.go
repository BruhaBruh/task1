package middleware

import (
	"log/slog"
	"time"

	"github.com/BruhaBruh/producer/pkg/logging"
	"github.com/gofiber/fiber/v3"
)

func Logging(logger *slog.Logger) fiber.Handler {
	return func(c fiber.Ctx) error {
		start := time.Now()
		requestLogger := logger.With(
			slog.String("method", c.Method()),
			slog.String("path", c.Path()),
			slog.String("ip", c.IP()),
			slog.String("user_agent", c.UserAgent()),
			slog.Group("request",
				slog.String("id", c.RequestID()),
				slog.Int("length", len(c.Request().Body())),
			),
		)

		reqCtx := logging.ContextWithLogger(c.Context(), requestLogger)
		c.SetContext(reqCtx)

		err := c.Next()
		end := time.Since(start)

		l := logging.L(c.Context())
		l = l.With(
			slog.Int("status", c.Response().StatusCode()),
			slog.String("latency", end.String()),
			slog.Int64("latency_in_ms", end.Milliseconds()),
			slog.Group("response",
				slog.Int("length", len(c.Response().Body())),
			),
		)
		if err != nil {
			l = l.With(slog.Any("error", err))
		}
		l.Info("http request")

		return err
	}
}
