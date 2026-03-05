package msgprocessor

import "github.com/BruhaBruh/consumer/internal/model"

type processResult struct {
	Success      bool
	ValidEvents  []*model.PageView
	FailedOffset map[int32]int64 // partition -> offset
}
