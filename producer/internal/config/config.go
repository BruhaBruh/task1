package config

import (
	"errors"

	"github.com/BruhaBruh/producer/pkg/utils/validation"
	env "github.com/caarlos0/env/v11"
	"github.com/go-playground/validator/v10"
	"github.com/joho/godotenv"
)

type Config struct {
	ServiceName       string `env:"SERVICE_NAME" envDefault:""`
	Port              uint16 `env:"PORT" envDefault:"8080" validate:"port"`
	PartitionStrategy string `env:"PARTITION_STRATEGY" envDefault:"key" validate:"oneof=key round-robin random"`
	Kafka             KafkaConfig
	Generator         GeneratorConfig
	Batch             BatchConfig
	Logger            LoggerConfig
}

func Load() (*Config, error) {
	_ = godotenv.Load("config.env")

	var cfg Config
	err := env.Parse(&cfg)
	if err != nil {
		return nil, errors.Join(ErrFailedParseEnvVariables, err)
	}

	validate, _ := validation.New(
		validation.WithJSONFieldNames(),
	)

	if err = validate.Struct(&cfg); err != nil {
		if validationErrs, ok := err.(validator.ValidationErrors); ok {
			return nil, errors.Join(ErrInvalidField, validationErrs)
		}
		return nil, errors.Join(ErrInvalidConfig, err)
	}

	return &cfg, nil
}
