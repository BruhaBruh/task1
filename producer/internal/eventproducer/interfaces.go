package eventproducer

import (
	"time"

	"github.com/BruhaBruh/producer/internal/model"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type Metrics interface {
	IncErrors()
	IncDuplicates()
}

type Generator interface {
	Generate() (*model.PageViewEvent, error)
	GenerateError() ([]byte, error)
	Delay() time.Duration
	ShouldGenerateDuplicate() bool
	ShouldGenerateError() bool
}

type KafkaProducer interface {
	SendSync(msg *kafka.Message) error
	SendAsync(msg *kafka.Message)
	PartitionsSize() int
}

type PartitionStrategy interface {
	GetPartition(key []byte, numPartitions int) int32
}
