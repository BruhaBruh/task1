package delivery

import (
	v1 "github.com/BruhaBruh/producer/internal/delivery/http/api/v1"
	"github.com/BruhaBruh/producer/internal/delivery/http/health"
	"github.com/BruhaBruh/producer/internal/delivery/http/metrics"
	"github.com/BruhaBruh/producer/pkg/utils/ready"
)

type Handler struct {
	generator Generator
	Health    *health.Handler
	Metrics   *metrics.Handler
	ApiV1     *v1.Handler
}

func NewHandler(generator Generator, toCheckReady ...ready.Ready) *Handler {
	return &Handler{
		generator: generator,
		Health:    health.NewHandler(toCheckReady),
		Metrics:   metrics.NewHandler(),
		ApiV1:     v1.NewHandler(generator),
	}
}
