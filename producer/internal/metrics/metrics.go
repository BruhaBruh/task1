package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	sentTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kafka_producer_sent_total",
		Help: "Total number of messages sent to Kafka",
	})

	errorTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kafka_producer_errors_total",
		Help: "Total number of errors occurred during sending",
	})

	duplicateTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kafka_producer_duplicates_total",
		Help: "Total number of duplicate messages sent",
	})

	sendLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "kafka_producer_send_latency_seconds",
		Help:    "Latency of sending messages to Kafka in seconds",
		Buckets: prometheus.DefBuckets,
	})

	batchSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "kafka_producer_batch_size",
		Help:    "Size of batch messages",
		Buckets: []float64{1, 10, 50, 100, 500, 1000, 5000, 10000},
	})
)

type Metrics struct {
}

func New() *Metrics {
	return &Metrics{}
}

func (m *Metrics) IncSent() {
	sentTotal.Inc()
}

func (m *Metrics) IncErrors() {
	errorTotal.Inc()
}

func (m *Metrics) IncDuplicates() {
	duplicateTotal.Inc()
}

func (m *Metrics) ObserveLatency(seconds float64) {
	sendLatency.Observe(seconds)
}

func (m *Metrics) ObserveBatchSize(size float64) {
	batchSize.Observe(size)
}
