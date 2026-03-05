package msgprocessor

import (
	"context"

	"github.com/BruhaBruh/consumer/internal/model"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type Metrics interface {
	IncProcessed(n ...int)
	IncErrors()
	IncDLQ()
	ObserveBatchSize(size float64)
	ObserveProcessLatency(seconds float64)
}

type Kafka interface {
	Poll() ([]model.RawMessage, error)
	CommitOffsets(offsets map[kafka.TopicPartition]kafka.Offset) error
}

type EventStorage interface {
	InsertPageViewBatch(ctx context.Context, events []*model.PageView) error
}

type DLQ interface {
	SendToDLQWithRetry(ctx context.Context, event *model.PageView) error
}
