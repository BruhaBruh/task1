package config

type ClickHouseConfig struct {
	Addr     []string `env:"CLICKHOUSE_ADDR" envSeparator:"," validate:"required,min=1,dive,hostname_port"`
	Database string   `env:"CLICKHOUSE_DATABASE" validate:"required"`
	Username string   `env:"CLICKHOUSE_USERNAME" validate:"required"`
	Password string   `env:"CLICKHOUSE_PASSWORD"`
}
