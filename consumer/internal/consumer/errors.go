package consumer

import "errors"

var (
	ErrInvalidConsumerOptions      = errors.New("invalid consumer options")
	ErrInvalidPollerOptions        = errors.New("invalid poller options")
	ErrFailedToCreateKafkaConsumer = errors.New("failed to create kafka consumer")
	ErrFailedToCreatePoller        = errors.New("failed to create poller")
	ErrFailedToSubscribeToTopic    = errors.New("failed to subscribe to topic")
	ErrTopicIsUnavailable          = errors.New("topic is unavailable")
	ErrInvalidEventType            = errors.New("invalid event type")
	ErrConsumerClosed              = errors.New("consumer closed")
	ErrInvalidPollMode             = errors.New("invalid poll mode")
	ErrFailedToCommitOffsets       = errors.New("failed to commit offsets")
)
