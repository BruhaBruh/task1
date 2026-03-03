package strategy

import (
	"math/rand/v2"
)

type randomPartitionStrategy struct{}

func newRandomPartitionStrategy() *randomPartitionStrategy {
	return &randomPartitionStrategy{}
}

func (s *randomPartitionStrategy) GetPartition(key []byte, numPartitions int) int32 {
	return rand.Int32N(int32(numPartitions))
}
