package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
)

type Metrics struct {
	processedTotal prometheus.Counter
	errorTotal     prometheus.Counter
	dlqTotal       prometheus.Counter
	processLatency prometheus.Histogram
	batchSize      prometheus.Histogram
}

func New(registerer prometheus.Registerer) *Metrics {
	processedTotal := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "kafka_consumer_processed_total",
		Help: "Total number of messages processed successfully",
	})

	errorTotal := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "kafka_consumer_errors_total",
		Help: "Total number of errors occurred during processing",
	})

	dlqTotal := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "kafka_consumer_dlq_total",
		Help: "Total number of messages sent to dead letter queue",
	})

	processLatency := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "kafka_consumer_process_latency_seconds",
		Help:    "Latency of processing batches in seconds",
		Buckets: prometheus.DefBuckets,
	})

	batchSize := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "kafka_consumer_batch_size",
		Help:    "Size of consumed batches",
		Buckets: []float64{1, 10, 50, 100, 500, 1000, 5000, 10000},
	})

	registerer.MustRegister(
		processedTotal,
		errorTotal,
		dlqTotal,
		processLatency,
		batchSize,
	)

	return &Metrics{
		processedTotal: processedTotal,
		errorTotal:     errorTotal,
		dlqTotal:       dlqTotal,
		processLatency: processLatency,
		batchSize:      batchSize,
	}
}

func (m *Metrics) IncProcessed(n ...int) {
	v := 1
	if len(n) > 0 {
		v = n[0]
	}
	m.processedTotal.Add(float64(v))
}

func (m *Metrics) IncErrors() {
	m.errorTotal.Inc()
}

func (m *Metrics) IncDLQ() {
	m.dlqTotal.Inc()
}

func (m *Metrics) ObserveProcessLatency(seconds float64) {
	m.processLatency.Observe(seconds)
}

func (m *Metrics) ObserveBatchSize(size float64) {
	m.batchSize.Observe(size)
}
