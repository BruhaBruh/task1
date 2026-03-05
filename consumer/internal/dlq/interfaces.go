package dlq

import (
	"context"

	"github.com/BruhaBruh/consumer/internal/model"
)

type EventStorage interface {
	InsertPageView(ctx context.Context, event *model.PageView) error
}
