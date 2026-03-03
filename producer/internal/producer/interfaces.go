package producer

type Metrics interface {
	IncSent()
	IncErrors()
	ObserveLatency(seconds float64)
	ObserveBatchSize(size float64)
}
