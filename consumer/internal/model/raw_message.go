package model

import (
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type RawMessage struct {
	Key            []byte
	Value          []byte
	TopicPartition kafka.TopicPartition
	Timestamp      time.Time
}
