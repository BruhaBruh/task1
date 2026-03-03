package health

import (
	"sync"

	"github.com/BruhaBruh/producer/pkg/utils/ready"
	"github.com/gofiber/fiber/v3"
)

type Handler struct {
	toCheckReady []ready.Ready
}

func NewHandler(toCheckReady []ready.Ready) *Handler {
	return &Handler{
		toCheckReady: toCheckReady,
	}
}

func (h *Handler) GetLive(c fiber.Ctx) error {
	return c.SendStatus(fiber.StatusOK)
}

func (h *Handler) GetReady(c fiber.Ctx) error {
	isReady := true
	var wg sync.WaitGroup
	wg.Add(len(h.toCheckReady))
	for _, r := range h.toCheckReady {
		go func() {
			defer wg.Done()
			if v := r.IsReady(c); !v {
				isReady = false
			}
		}()
	}

	wg.Wait()

	if isReady {
		return c.SendStatus(fiber.StatusOK)
	}
	return c.SendStatus(fiber.StatusServiceUnavailable)
}
