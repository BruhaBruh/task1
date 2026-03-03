package mode

import (
	"log/slog"

	"github.com/BruhaBruh/producer/internal/generator"
	"github.com/BruhaBruh/producer/pkg/logging"
	"github.com/BruhaBruh/producer/pkg/utils/validation"
	"github.com/go-playground/validator/v10"
	"github.com/gofiber/fiber/v3"
)

type Handler struct {
	generator Generator
}

func NewHandler(generator Generator) *Handler {
	return &Handler{
		generator: generator,
	}
}

type Generator interface {
	GetMode() generator.Mode
	SetMode(mode generator.Mode)
}

func (h *Handler) GetMode(c fiber.Ctx) error {
	return c.JSON(map[string]string{
		"mode": h.generator.GetMode(),
	})
}

func (h *Handler) SetMode(c fiber.Ctx) error {
	dto := new(struct {
		Mode string `json:"mode" validate:"required,oneof=regular burst night"`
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

	h.generator.SetMode(dto.Mode)

	return c.JSON(map[string]string{
		"mode": h.generator.GetMode(),
	})
}
