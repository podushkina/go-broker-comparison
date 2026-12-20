package consumer

import (
	"maps"
	"time"

	"github.com/podushkina/go-broker-comparison/internal/event"
)

// BusinessStats counts successful Handler calls, before ACK. Redeliveries count
// again. Like Handler and Stats, it is used sequentially, without shared globals.
type BusinessStats struct {
	runs map[string]OrderTotals
}

type OrderTotals struct {
	Count       int64
	AmountCents int64
}

func (s *BusinessStats) record(order event.OrderCreated) {
	if s.runs == nil {
		s.runs = make(map[string]OrderTotals)
	}
	totals := s.runs[order.RunID]
	totals.Count++
	totals.AmountCents += order.AmountCents
	s.runs[order.RunID] = totals
}

// Snapshot returns a copy so callers cannot change Handler's counters.
func (s *BusinessStats) Snapshot() map[string]OrderTotals {
	return maps.Clone(s.runs)
}

// Stats is used by the sequential Service, not concurrently. It records only
// deliveries with a successful Handler and a successful local ACK/commit call.
type Stats struct {
	startedAt   time.Time
	finishedAt  time.Time
	count       int64
	amountCents int64
	latency     time.Duration
}

type Summary struct {
	Count          int64
	AmountCents    int64
	Duration       time.Duration
	Throughput     float64
	AverageLatency time.Duration
}

func (s *Stats) Start(at time.Time) {
	if s.startedAt.IsZero() {
		s.startedAt = at
	}
}

func (s *Stats) Record(order event.OrderCreated, receivedAt time.Time) {
	s.count++
	s.amountCents += order.AmountCents
	latency := receivedAt.Sub(order.CreatedAt)
	if latency > 0 {
		s.latency += latency
	}
}

func (s *Stats) Finish(at time.Time) { s.finishedAt = at }

func (s *Stats) Snapshot(now time.Time) Summary {
	result := Summary{Count: s.count, AmountCents: s.amountCents}
	if s.startedAt.IsZero() {
		return result
	}
	end := s.finishedAt
	if end.IsZero() {
		end = now
	}
	if end.After(s.startedAt) {
		result.Duration = end.Sub(s.startedAt)
		result.Throughput = float64(s.count) / result.Duration.Seconds()
	}
	if s.count > 0 {
		result.AverageLatency = s.latency / time.Duration(s.count)
	}
	return result
}
