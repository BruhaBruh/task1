package delivery

import (
	"github.com/BruhaBruh/consumer/internal/delivery/http/health"
	"github.com/BruhaBruh/consumer/internal/delivery/http/metrics"
	"github.com/BruhaBruh/consumer/pkg/utils/ready"
)

type Handler struct {
	Health  *health.Handler
	Metrics *metrics.Handler
}

func NewHandler(toCheckReady ...ready.Ready) *Handler {
	return &Handler{
		Health:  health.NewHandler(toCheckReady),
		Metrics: metrics.NewHandler(),
	}
}
