package logging

import (
	"log/slog"
	"os"
)

const (
	defaultLevel       = slog.LevelInfo
	defaultServiceName = ""
	defaultAddSource   = true
	defaultIsJSON      = true
	defaultSetDefault  = true
)

func New(opts ...LoggerOption) *slog.Logger {
	config := &LoggerOptions{
		Level:       defaultLevel,
		ServiceName: defaultServiceName,
		AddSource:   defaultAddSource,
		IsJSON:      defaultIsJSON,
		SetDefault:  defaultSetDefault,
	}

	for _, opt := range opts {
		opt(config)
	}

	handlerOptions := &slog.HandlerOptions{
		AddSource: config.AddSource,
		Level:     config.Level,
	}

	var h slog.Handler = slog.NewTextHandler(os.Stdout, handlerOptions)
	if config.IsJSON {
		h = slog.NewJSONHandler(os.Stdout, handlerOptions)
	}

	logger := slog.New(h)
	if config.ServiceName != "" {
		logger = logger.With(slog.String("service", config.ServiceName))
	}

	if config.SetDefault {
		slog.SetDefault(logger)
	}

	return logger
}
