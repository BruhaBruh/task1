package config

type KafkaConfig struct {
	Brokers []string `env:"KAFKA_BROKERS" envSeparator:"," validate:"required,min=1,dive,hostname_port"`
	Topic   string   `env:"KAFKA_TOPIC" validate:"required"`
	GroupID string   `env:"KAFKA_GROUP_ID" validate:"required"`
}
