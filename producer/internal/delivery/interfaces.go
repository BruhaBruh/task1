package delivery

import (
	"github.com/BruhaBruh/producer/internal/generator"
)

type Generator interface {
	GetMode() generator.Mode
	SetMode(mode generator.Mode)
	GetSpeed() int64
	SetSpeed(eventsPerSecond int64)
}
