package config

type PollConfig struct {
	Mode      string `env:"POLL_MODE" envDefault:"hybrid" validate:"oneof=batch time-based hybrid"`
	BatchSize int    `env:"POLL_BATCH_SIZE" envDefault:"500" validate:"gt=1"`
	TimeoutMs int    `env:"POLL_TIMEOUT_MS" envDefault:"5000" validate:"gt=0"`
}
