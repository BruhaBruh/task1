package config

type BatchConfig struct {
	Enabled   bool `env:"BATCH_ENABLED" envDefault:"false"`
	Size      int  `env:"BATCH_SIZE" envDefault:"100" validate:"gt=1"`
	TimeoutMs int  `env:"BATCH_TIMEOUT_MS" envDefault:"5000" validate:"gt=0"`
}
