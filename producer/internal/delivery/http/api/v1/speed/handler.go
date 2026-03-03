package speed

import (
	"log/slog"

	"github.com/BruhaBruh/producer/pkg/logging"
	"github.com/BruhaBruh/producer/pkg/utils/validation"
	"github.com/go-playground/validator/v10"
	"github.com/gofiber/fiber/v3"
)

type Handler struct {
	generator Generator
}

type Generator interface {
	GetSpeed() int64
	SetSpeed(eventsPerSecond int64)
}

func NewHandler(generator Generator) *Handler {
	return &Handler{
		generator: generator,
	}
}

func (h *Handler) GetSpeed(c fiber.Ctx) error {
	return c.JSON(map[string]int64{
		"eventsPerSecond": h.generator.GetSpeed(),
	})
}

func (h *Handler) SetSpeed(c fiber.Ctx) error {
	dto := new(struct {
		EventsPerSecond int64 `json:"eventsPerSecond" validate:"required,gte=1,lte=100"`
	})

	if err := c.Bind().JSON(dto); err != nil {
		logging.L(c.Context()).With(
			slog.Any("error", err),
		).Debug("invalid input")
		return c.Status(fiber.StatusBadRequest).JSON(map[string]string{
			"error": "invalid input",
		})
	}

	validate, translator := validation.V(c.Context())
	if err := validate.Struct(dto); err != nil {
		if validationErrs, ok := err.(validator.ValidationErrors); ok {
			return c.Status(fiber.StatusBadRequest).JSON(map[string]any{
				"error":  "invalid input",
				"fields": validation.JSONError(translator, validationErrs),
			})
		}
		return c.Status(fiber.StatusBadRequest).JSON(map[string]string{
			"error": "invalid input",
		})
	}

	h.generator.SetSpeed(dto.EventsPerSecond)

	return c.JSON(map[string]int64{
		"eventsPerSecond": h.generator.GetSpeed(),
	})
}
