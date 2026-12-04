package consumer

import "github.com/xeeshan16/payment-simulator/internal/metrics"

// Metrics counts retries and dead-lettered records, labelled by consumer
// name. Create it once per registry and share it between consumers: the
// metric names can only be registered once.
type Metrics struct {
	retries      *metrics.CounterVec
	deadLettered *metrics.CounterVec
}

// NewMetrics registers paysim_consumer_retries_total and
// paysim_consumer_dead_lettered_total on reg.
func NewMetrics(reg *metrics.Registry) *Metrics {
	return &Metrics{
		retries: reg.NewCounterVec("paysim_consumer_retries_total",
			"Failed handling attempts that will be retried, either after a backoff or once a paused partition resumes.",
			"consumer"),
		deadLettered: reg.NewCounterVec("paysim_consumer_dead_lettered_total",
			"Records published to the dead-letter topic.",
			"consumer"),
	}
}

// register creates the consumer's series at zero, so they are exported from
// the first scrape.
func (m *Metrics) register(name string) {
	if m == nil {
		return
	}
	m.retries.Add(0, name)
	m.deadLettered.Add(0, name)
}

func (m *Metrics) retried(name string) {
	if m != nil {
		m.retries.Inc(name)
	}
}

func (m *Metrics) deadLetter(name string) {
	if m != nil {
		m.deadLettered.Inc(name)
	}
}
