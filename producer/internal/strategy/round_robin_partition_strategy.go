package strategy

import (
	"sync/atomic"
)

type roundRobinPartitionStrategy struct {
	counter atomic.Uint32
}

func newRoundRobinPartitionStrategy() *roundRobinPartitionStrategy {
	return &roundRobinPartitionStrategy{}
}

func (s *roundRobinPartitionStrategy) GetPartition(key []byte, numPartitions int) int32 {
	partition := s.counter.Load() % uint32(numPartitions)
	s.counter.Add(1)
	return int32(partition)
}
