package main

import (
	"log/slog"
	"os"

	"github.com/BruhaBruh/consumer/internal/app"
	"github.com/BruhaBruh/consumer/internal/config"
	"github.com/BruhaBruh/consumer/pkg/logging"
	executor "github.com/BruhaBruh/consumer/pkg/utils/app"
)

func main() {
	logger := logging.New(logging.WithSetDefault(false))
	cfg, err := config.Load()
	if err != nil {
		logger.With(slog.Any("error", err)).Error("fail to load config")
		os.Exit(1)
	}

	logger = logging.New(
		logging.WithServiceName(cfg.ServiceName),
		logging.WithLevel(cfg.Logger.Level),
		logging.WithAddSource(cfg.Logger.WithSource),
		logging.WithIsJSON(cfg.Logger.IsJSON),
	)

	a := app.New(cfg, logger)

	if err := executor.Run(a); err != nil {
		logger.With(slog.Any("error", err)).Error("failed to run application")
		os.Exit(1)
	}
}
