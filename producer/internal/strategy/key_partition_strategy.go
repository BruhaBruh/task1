package strategy

import (
	"hash/fnv"
	"math"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type keyPartitionStrategy struct{}

func newKeyPartitionStrategy() *keyPartitionStrategy {
	return &keyPartitionStrategy{}
}

func (s *keyPartitionStrategy) GetPartition(key []byte, numPartitions int) int32 {
	if len(key) == 0 {
		return kafka.PartitionAny
	}

	h := fnv.New32a()
	h.Write(key)
	hash := h.Sum32()

	absolute := math.Abs(float64(int32(hash) % int32(numPartitions)))
	return int32(absolute)
}
