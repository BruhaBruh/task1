package model

import "time"

type PageView struct {
	EventDate      string
	EventTime      time.Time
	PageID         string
	UserID         string
	DurationMs     uint32
	UserAgent      string
	IPAddress      string
	Region         string
	IsBounce       uint8
	KafkaOffset    int64
	KafkaPartition int32
	RawMessage     string
	ProcessedTime  time.Time
}
