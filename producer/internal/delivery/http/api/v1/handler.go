package v1

import (
	"github.com/BruhaBruh/producer/internal/delivery/http/api/v1/mode"
	"github.com/BruhaBruh/producer/internal/delivery/http/api/v1/speed"
	"github.com/BruhaBruh/producer/internal/generator"
)

type Handler struct {
	generator Generator
	Mode      *mode.Handler
	Speed     *speed.Handler
}

type Generator interface {
	GetMode() generator.Mode
	SetMode(mode generator.Mode)
	GetSpeed() int64
	SetSpeed(eventsPerSecond int64)
}

func NewHandler(generator Generator) *Handler {
	return &Handler{
		Mode:  mode.NewHandler(generator),
		Speed: speed.NewHandler(generator),
	}
}
