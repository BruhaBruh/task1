package msgprocessor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/BruhaBruh/consumer/internal/model"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type msgProcessor struct {
	logger  *slog.Logger
	kafka   Kafka
	storage EventStorage
	dlq     DLQ
	metrics Metrics

	stopCh chan struct{}
	wg     sync.WaitGroup
}

func New(
	logger *slog.Logger,
	kafka Kafka,
	storage EventStorage,
	dlq DLQ,
	metrics Metrics,
) *msgProcessor {
	return &msgProcessor{
		logger:  logger,
		kafka:   kafka,
		storage: storage,
		dlq:     dlq,
		metrics: metrics,
		stopCh:  make(chan struct{}),
	}
}

func (p *msgProcessor) Start(ctx context.Context) error {
	p.wg.Go(func() {
		for {
			select {
			case <-p.stopCh:
				return
			default:
				p.run()
			}
		}
	})

	return nil
}

func (p *msgProcessor) Stop(ctx context.Context) error {
	p.stopCh <- struct{}{}

	p.wg.Wait()

	return nil
}

func (p *msgProcessor) run() {
	messages, err := p.kafka.Poll()
	if err != nil {
		p.logger.With(slog.Any("error", err)).Error("failed to poll events")
		return
	}
	p.metrics.ObserveBatchSize(float64(len(messages)))

	startTime := time.Now()
	result, err := p.processBatch(messages)
	if err != nil {
		p.logger.With(slog.Any("error", err)).Error("failed to process batch")
	}
	p.metrics.ObserveProcessLatency(time.Since(startTime).Seconds())

	offsets := p.computeOffsets(messages, result.FailedOffset)

	if len(offsets) > 0 {
		if err = p.kafka.CommitOffsets(offsets); err != nil {
			p.logger.With(slog.Any("error", err)).Error("failed to commit offsets")
		}
	}
}

func (p *msgProcessor) processBatch(messages []model.RawMessage) (*processResult, error) {
	result := &processResult{
		Success:      true,
		ValidEvents:  make([]*model.PageView, 0, len(messages)),
		FailedOffset: make(map[int32]int64),
	}

	ctx := context.Background()

	for _, msg := range messages {
		pageView, err := p.validateAndParse(msg)
		if err != nil {
			p.metrics.IncErrors()
			result.Success = false
			result.FailedOffset[msg.TopicPartition.Partition] = int64(msg.TopicPartition.Offset)
			if sendErr := p.dlq.SendToDLQWithRetry(ctx, pageView); sendErr != nil {
				p.logger.With(
					slog.Any("error", sendErr),
					slog.Int("partition", int(msg.TopicPartition.Partition)),
					slog.Int64("offset", int64(msg.TopicPartition.Offset)),
				).Error("failed to send to DLQ")
			}
			p.metrics.IncDLQ()
			continue
		}

		result.ValidEvents = append(result.ValidEvents, pageView)
	}

	if len(result.ValidEvents) > 0 {
		if err := p.storage.InsertPageViewBatch(ctx, result.ValidEvents); err != nil {
			p.metrics.IncErrors()
			p.logger.With(slog.Any("error", err)).Error("failed to insert batch to clickhouse")
			result.Success = false
			return result, err
		}
		p.metrics.IncProcessed(len(result.ValidEvents))
	}

	return result, nil
}

func (p *msgProcessor) computeOffsets(messages []model.RawMessage, failedOffset map[int32]int64) map[kafka.TopicPartition]kafka.Offset {
	offsets := make(map[kafka.TopicPartition]kafka.Offset)

	for _, msg := range messages {
		if _, failed := failedOffset[msg.TopicPartition.Partition]; failed {
			continue
		}
		topicPartition := kafka.TopicPartition{
			Topic:     msg.TopicPartition.Topic,
			Partition: msg.TopicPartition.Partition,
		}
		if existing, ok := offsets[topicPartition]; !ok || int64(msg.TopicPartition.Offset) > int64(existing) {
			offsets[topicPartition] = kafka.Offset(msg.TopicPartition.Offset + 1)
		}
	}

	return offsets
}

func (p *msgProcessor) validateAndParse(msg model.RawMessage) (*model.PageView, error) {
	var event model.PageViewEvent

	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return &model.PageView{
			EventDate:      time.Now().Format("2006-01-02"),
			EventTime:      msg.Timestamp,
			PageID:         "",
			UserID:         "",
			DurationMs:     0,
			UserAgent:      "",
			IPAddress:      "::",
			Region:         "",
			IsBounce:       0,
			KafkaOffset:    int64(msg.TopicPartition.Offset),
			KafkaPartition: msg.TopicPartition.Partition,
			RawMessage:     string(msg.Value),
			ProcessedTime:  time.Now(),
		}, fmt.Errorf("invalid json: %w", err)
	}

	if event.PageID == "" {
		return p.toPageView(&event, msg), fmt.Errorf("empty page_id")
	}

	if event.ViewDuration < 0 {
		return p.toPageView(&event, msg), fmt.Errorf("negative duration: %d", event.ViewDuration)
	}

	return p.toPageView(&event, msg), nil
}

func (p *msgProcessor) toPageView(event *model.PageViewEvent, msg model.RawMessage) *model.PageView {
	return &model.PageView{
		EventDate:      time.Now().Format("2006-01-02"),
		EventTime:      event.Timestamp,
		PageID:         event.PageID,
		UserID:         event.UserID,
		DurationMs:     uint32(event.ViewDuration),
		UserAgent:      event.UserAgent,
		IPAddress:      p.parseIP(event.IPAddress),
		Region:         event.Region,
		IsBounce:       p.boolToUint8(event.IsBounce),
		KafkaOffset:    int64(msg.TopicPartition.Offset),
		KafkaPartition: msg.TopicPartition.Partition,
		RawMessage:     string(msg.Value),
		ProcessedTime:  time.Now(),
	}
}

func (p *msgProcessor) parseIP(ipStr string) string {
	if ipStr == "" {
		return "::"
	}

	ip := net.ParseIP(ipStr)
	if ip == nil {
		return "::"
	}

	if ipv4 := ip.To4(); ipv4 != nil {
		return "::ffff:" + ipv4.String()
	}

	return ip.String()
}

func (p *msgProcessor) boolToUint8(b bool) uint8 {
	if b {
		return 1
	}
	return 0
}
