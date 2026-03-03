package validation

import (
	"reflect"
	"strings"

	enLocale "github.com/go-playground/locales/en"
	ruLocale "github.com/go-playground/locales/ru"
	ut "github.com/go-playground/universal-translator"
	"github.com/go-playground/validator/v10"
	enTranslations "github.com/go-playground/validator/v10/translations/en"
	ruTranslations "github.com/go-playground/validator/v10/translations/ru"
)

const (
	defaultJSONFieldNames = false
	defaultLocale         = NoneLocale
)

func New(opts ...ValidationOption) (*validator.Validate, ut.Translator) {
	config := &ValidationOptions{
		JSONFieldNames: defaultJSONFieldNames,
		Locale:         defaultLocale,
	}

	for _, opt := range opts {
		opt(config)
	}

	validate := validator.New(validator.WithRequiredStructEnabled())
	if config.JSONFieldNames {
		validate.RegisterTagNameFunc(func(fld reflect.StructField) string {
			name := strings.SplitN(fld.Tag.Get("json"), ",", 2)[0]
			if name == "-" {
				return ""
			}
			return name
		})
	}

	if config.Locale == NoneLocale {
		return validate, nil
	}

	en := enLocale.New()
	uni := ut.New(en, en)
	if config.Locale == RussianLocale {
		ru := ruLocale.New()
		uni = ut.New(en, ru)
	}
	translator, _ := uni.GetTranslator(string(config.Locale))
	if config.Locale == EnglishLocale {
		enTranslations.RegisterDefaultTranslations(validate, translator)
	}
	if config.Locale == RussianLocale {
		ruTranslations.RegisterDefaultTranslations(validate, translator)
	}
	return validate, translator
}

func JSONError(
	translator ut.Translator,
	validationErrs validator.ValidationErrors,
) map[string]string {
	res := make(map[string]string)
	for _, e := range validationErrs {
		res[e.Field()] = e.Translate(translator)
	}
	return res
}
