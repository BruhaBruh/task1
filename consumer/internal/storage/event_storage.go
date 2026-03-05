package storage

import (
	"context"

	"github.com/BruhaBruh/consumer/internal/model"
	"github.com/ClickHouse/clickhouse-go/v2"
)

type eventStorage struct {
	conn clickhouse.Conn
}

func NewEventStorage(conn *clickhouse.Conn) *eventStorage {
	return &eventStorage{
		conn: *conn,
	}
}

func (s *eventStorage) InsertPageView(ctx context.Context, event *model.PageView) error {
	return s.InsertPageViewBatch(ctx, []*model.PageView{event})
}

func (s *eventStorage) InsertPageViewBatch(ctx context.Context, events []*model.PageView) error {
	batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO page_views_raw")
	if err != nil {
		return err
	}

	for _, event := range events {
		if err := batch.Append(
			event.EventDate,
			event.EventTime,
			event.PageID,
			event.UserID,
			event.DurationMs,
			event.UserAgent,
			event.IPAddress,
			event.Region,
			event.IsBounce,
			event.KafkaOffset,
			event.KafkaPartition,
			event.RawMessage,
			event.ProcessedTime,
		); err != nil {
			return err
		}
	}

	return batch.Send()
}
