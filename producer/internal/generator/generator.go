package generator

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"time"

	"sync/atomic"

	"github.com/BruhaBruh/producer/internal/config"
	"github.com/BruhaBruh/producer/internal/model"
	"github.com/corpix/uarand"
	"github.com/google/uuid"
	"syreclabs.com/go/faker"
)

type Mode = string

const (
	Regular Mode = "regular"
	Burst   Mode = "burst"
	Night   Mode = "night"
)

type generator struct {
	mode            atomic.Value
	eventsPerSecond int64
	errorRate       float64
	duplicateRate   float64
	pageIDs         []string
	regions         []string
}

func New(cfg *config.GeneratorConfig) *generator {
	g := &generator{
		eventsPerSecond: cfg.EventsPerSecond,
		errorRate:       cfg.ErrorRate,
		duplicateRate:   cfg.DuplicateRate,
		pageIDs:         []string{"home", "products", "cart", "checkout", "about", "contacts", "search", "profile"},
		regions: []string{
			"us-east", "us-west", "eu-west", "eu-east",
			"asia-east", "asia-south", "sa-east", "au-south",
		},
	}
	g.SetMode(cfg.Mode)
	return g
}

func (g *generator) Generate() (*model.PageViewEvent, error) {
	pageID, err := g.random(g.pageIDs)
	if err != nil {
		return nil, err
	}
	region, err := g.random(g.regions)
	if err != nil {
		return nil, err
	}

	duration := g.duration()

	ip, err := g.random([]string{faker.Internet().IpV4Address(), faker.Internet().IpV6Address()})
	if err != nil {
		return nil, err
	}

	return &model.PageViewEvent{
		PageID:       pageID,
		UserID:       uuid.NewString(),
		ViewDuration: duration,
		Timestamp:    time.Now(),
		UserAgent:    uarand.GetRandom(),
		IPAddress:    ip,
		Region:       region,
		IsBounce:     duration < 5000,
	}, nil
}

func (g *generator) GenerateError() ([]byte, error) {
	errorType := rand.IntN(3)
	switch errorType {
	case 0:
		region, err := g.random(g.regions)
		if err != nil {
			return nil, err
		}
		event := &model.PageViewEvent{
			PageID:       "",
			UserID:       uuid.NewString(),
			ViewDuration: -g.duration(),
			Timestamp:    time.Now(),
			Region:       region,
		}
		data, err := json.Marshal(event)
		if err != nil {
			return nil, errors.Join(errors.New("fail marshal"), err)
		}
		return data, nil
	case 1:
		region, err := g.random(g.regions)
		if err != nil {
			return nil, err
		}
		event := &model.PageViewEvent{
			PageID:       "home",
			UserID:       uuid.NewString(),
			ViewDuration: -g.duration(),
			Timestamp:    time.Now(),
			Region:       region,
		}
		data, err := json.Marshal(event)
		if err != nil {
			return nil, errors.Join(errors.New("fail marshal"), err)
		}
		return data, nil
	case 2:
		return []byte(`{invalid json data missing quotes`), nil
	default:
		return nil, errors.New("unknown error type")
	}
}

func (g *generator) Delay() time.Duration {
	mode := g.GetMode()
	eventsPerSecond := g.GetSpeed()

	switch mode {
	case Regular:
		if eventsPerSecond <= 0 {
			eventsPerSecond = 5
		}
		return time.Duration(1000/eventsPerSecond) * time.Millisecond
	case Burst:
		return 10 * time.Millisecond
	case Night:
		return 10 * time.Second
	default:
		return time.Second
	}
}

func (g *generator) ShouldGenerateDuplicate() bool {
	if g.duplicateRate == 0 {
		return false
	}
	return rand.Float64() <= g.duplicateRate
}

func (g *generator) ShouldGenerateError() bool {
	if g.errorRate == 0 {
		return false
	}
	return rand.Float64() <= g.errorRate
}

func (g *generator) GetMode() Mode {
	return g.mode.Load().(Mode)
}

func (g *generator) SetMode(mode Mode) {
	g.mode.Store(mode)
}

func (g *generator) GetSpeed() int64 {
	return atomic.LoadInt64(&g.eventsPerSecond)
}

func (g *generator) SetSpeed(eventsPerSecond int64) {
	if eventsPerSecond < 1 {
		eventsPerSecond = 1
	}
	if eventsPerSecond > 100 {
		eventsPerSecond = 100
	}
	atomic.StoreInt64(&g.eventsPerSecond, eventsPerSecond)
}

func (g *generator) random(slice []string) (string, error) {
	if len(slice) == 0 {
		return "", errors.New("empty slice")
	}
	idx := rand.IntN(len(slice))
	return slice[idx], nil
}

func (g *generator) duration() int {
	if rand.Float64() <= 0.1 {
		return rand.IntN(5000)
	}
	return rand.IntN(590000) + 10000
}
