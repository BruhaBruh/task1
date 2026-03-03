package middleware

import (
	"github.com/BruhaBruh/producer/pkg/utils/validation"
	"github.com/gofiber/fiber/v3"
)

func Validation(opts ...validation.ValidationOption) fiber.Handler {
	validate, translator := validation.New(opts...)
	return func(c fiber.Ctx) error {
		reqCtx := validation.ContextWithValidation(c.Context(), validate, translator)
		c.SetContext(reqCtx)
		return c.Next()
	}
}
