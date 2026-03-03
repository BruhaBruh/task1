package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
)

type Metrics struct {
	sentTotal      prometheus.Counter
	errorTotal     prometheus.Counter
	duplicateTotal prometheus.Counter
	sendLatency    prometheus.Histogram
	batchSize      prometheus.Histogram
}

func New(registerer prometheus.Registerer) *Metrics {
	sentTotal := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "kafka_producer_sent_total",
		Help: "Total number of messages sent to Kafka",
	})

	errorTotal := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "kafka_producer_errors_total",
		Help: "Total number of errors occurred during sending",
	})

	duplicateTotal := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "kafka_producer_duplicates_total",
		Help: "Total number of duplicate messages sent",
	})

	sendLatency := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "kafka_producer_send_latency_seconds",
		Help:    "Latency of sending messages to Kafka in seconds",
		Buckets: prometheus.DefBuckets,
	})

	batchSize := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "kafka_producer_batch_size",
		Help:    "Size of batch messages",
		Buckets: []float64{1, 10, 50, 100, 500, 1000, 5000, 10000},
	})

	registerer.MustRegister(
		sentTotal,
		errorTotal,
		duplicateTotal,
		sendLatency,
		batchSize,
	)

	return &Metrics{
		sentTotal:      sentTotal,
		errorTotal:     errorTotal,
		duplicateTotal: duplicateTotal,
		sendLatency:    sendLatency,
		batchSize:      batchSize,
	}
}

func (m *Metrics) IncSent() {
	m.sentTotal.Inc()
}

func (m *Metrics) IncErrors() {
	m.errorTotal.Inc()
}

func (m *Metrics) IncDuplicates() {
	m.duplicateTotal.Inc()
}

func (m *Metrics) ObserveLatency(seconds float64) {
	m.sendLatency.Observe(seconds)
}

func (m *Metrics) ObserveBatchSize(size float64) {
	m.batchSize.Observe(size)
}
