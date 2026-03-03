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

func MapApiV1Routes(router fiber.Router, h *Handler) {
	router.Get("/speed", h.ApiV1.Speed.GetSpeed)
	router.Post("/speed", h.ApiV1.Speed.SetSpeed)
	router.Get("/mode", h.ApiV1.Mode.GetMode)
	router.Post("/mode", h.ApiV1.Mode.SetMode)
}
