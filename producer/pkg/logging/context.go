package logging

import (
	"context"
	"log/slog"
)

type loggerCtx struct{}

func ContextWithLogger(ctx context.Context, logger *slog.Logger) context.Context {
	return context.WithValue(ctx, loggerCtx{}, logger)
}

func LoggerFromContext(ctx context.Context) *slog.Logger {
	if logger, ok := ctx.Value(loggerCtx{}).(*slog.Logger); ok {
		return logger
	}
	return slog.Default()
}

// L shortcut for LoggerFromContext(ctx)
func L(ctx context.Context) *slog.Logger {
	return LoggerFromContext(ctx)
}
