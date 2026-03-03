package validation

import (
	"context"

	ut "github.com/go-playground/universal-translator"
	"github.com/go-playground/validator/v10"
)

type validateCtx struct{}

type translatorCtx struct{}

func ContextWithValidation(
	ctx context.Context,
	validate *validator.Validate,
	translator ut.Translator,
) context.Context {
	return context.WithValue(
		context.WithValue(ctx, validateCtx{}, validate),
		translatorCtx{}, translator,
	)
}

func ValidationFromContext(ctx context.Context) (*validator.Validate, ut.Translator) {
	validate, ok := ctx.Value(validateCtx{}).(*validator.Validate)
	if !ok {
		return nil, nil
	}
	translator, ok := ctx.Value(translatorCtx{}).(ut.Translator)
	if !ok {
		return validate, nil
	}
	return validate, translator
}

// V shortcut for ValidationFromContext(ctx)
func V(ctx context.Context) (*validator.Validate, ut.Translator) {
	return ValidationFromContext(ctx)
}
