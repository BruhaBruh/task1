package strategy

import "errors"

type PartitionStrategyType string

const (
	KeyPartitionStrategyType        PartitionStrategyType = "key"
	RoundRobinPartitionStrategyType PartitionStrategyType = "round-robin"
	RandomPartitionStrategyType     PartitionStrategyType = "random"
)

type PartitionStrategy interface {
	GetPartition(key []byte, numPartitions int) int32
}

func NewPartitionStrategy(strategyType PartitionStrategyType) (PartitionStrategy, error) {
	switch strategyType {
	case KeyPartitionStrategyType:
		return newKeyPartitionStrategy(), nil
	case RoundRobinPartitionStrategyType:
		return newRoundRobinPartitionStrategy(), nil
	case RandomPartitionStrategyType:
		return newRandomPartitionStrategy(), nil
	default:
		return nil, errors.New("invalid partition strategy")
	}
}
