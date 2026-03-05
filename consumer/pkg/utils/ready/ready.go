package ready

import "context"

type Ready interface {
	IsReady(ctx context.Context) bool
}
