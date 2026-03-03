package config

type GeneratorConfig struct {
	Mode            string  `env:"GENERATOR_MODE" envDefault:"regular" validate:"oneof=regular burst night"`
	EventsPerSecond int64   `env:"GENERATOR_EVENTS_PER_SECOND" envDefault:"1" validate:"gte=1,lte=100"`
	ErrorRate       float64 `env:"GENERATOR_ERROR_RATE" envDefault:"0.05" validate:"gte=0,lte=1"`
	DuplicateRate   float64 `env:"GENERATOR_DUPLICATE_RATE" envDefault:"0.01" validate:"gte=0,lte=1"`
}
