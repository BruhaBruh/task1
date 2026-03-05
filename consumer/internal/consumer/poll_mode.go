package consumer

type PollMode string

const (
	BatchPollMode     PollMode = "batch"
	TimeBasedPollMode PollMode = "time-based"
	HybridPollMode    PollMode = "hybrid"
)
