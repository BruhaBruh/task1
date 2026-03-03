package strategy

import (
	"hash/fnv"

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

	return int32(hash) % int32(numPartitions)
}
