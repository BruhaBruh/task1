package producer

import "errors"

var (
	ErrInvalidProducerOptions        = errors.New("invalid producer options")
	ErrInvalidBatcherOptions         = errors.New("invalid batcher options")
	ErrInvalidDeliveryHandlerOptions = errors.New("invalid delivery handler options")
	ErrFailedToCreateKafkaProducer   = errors.New("failed to create kafka producer")
	ErrFailedToCreateBatcher         = errors.New("failed to create batcher")
	ErrFailedToCreateDeliveryHandler = errors.New("failed to create delivery handler")
	ErrTopicIsUnavailable            = errors.New("topic is unavailable")
	ErrFailedToProduceMessage        = errors.New("failed to produce message")
	ErrSendSyncTimeout               = errors.New("send sync timeout")
	ErrFailedSendSync                = errors.New("failed to send sync message")
)
