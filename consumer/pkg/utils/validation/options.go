package validation

type ValidationOptions struct {
	JSONFieldNames bool
	Locale         Locale
}

type ValidationOption func(*ValidationOptions)

func WithJSONFieldNames(jsonFieldNames ...bool) ValidationOption {
	value := true
	if len(jsonFieldNames) > 0 {
		value = jsonFieldNames[0]
	}

	return func(o *ValidationOptions) {
		o.JSONFieldNames = value
	}
}

func WithLocale(locale Locale) ValidationOption {
	return func(o *ValidationOptions) {
		o.Locale = locale
	}
}
