package chclient

import "errors"

var (
	ErrFailedToOpen = errors.New("failed to open clickhouse client")
	ErrFailedStart  = errors.New("failed to start clickhouse client")
)
