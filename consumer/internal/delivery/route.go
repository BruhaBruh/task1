package delivery

import (
	"github.com/gofiber/fiber/v3"
)

func MapHealthRoute(router fiber.Router, h *Handler) {
	router.Get("/live", h.Health.GetLive)
	router.Get("/ready", h.Health.GetReady)
}

func MapMetricsRoute(router fiber.Router, h *Handler) {
	router.Get("/metrics", h.Metrics.GetMetrics)
}
