package consumer

import (
	"testing"
	"time"

	"github.com/podushkina/go-broker-comparison/internal/event"
)

func TestStatsBatch(t *testing.T) {
	start := time.Date(2026, 11, 7, 12, 0, 0, 0, time.UTC)
	var stats Stats
	stats.Start(start)
	stats.Record(event.OrderCreated{CreatedAt: start.Add(-2 * time.Second), AmountCents: 1000}, start)
	stats.Start(start.Add(time.Second)) // Must not reset the batch timer.
	stats.Record(event.OrderCreated{CreatedAt: start.Add(-3 * time.Second), AmountCents: 2000}, start.Add(time.Second))
	stats.Finish(start.Add(2 * time.Second))
	got := stats.Snapshot(start.Add(time.Hour))
	if got.Count != 2 || got.AmountCents != 3000 || got.Duration != 2*time.Second || got.Throughput != 1 || got.AverageLatency != 3*time.Second {
		t.Fatalf("unexpected summary: %+v", got)
	}
}

func TestStatsEmptyAndFutureTimestamp(t *testing.T) {
	now := time.Now()
	var stats Stats
	if got := stats.Snapshot(now); got != (Summary{}) {
		t.Fatalf("empty stats: %+v", got)
	}
	stats.Start(now)
	stats.Record(event.OrderCreated{CreatedAt: now.Add(time.Hour), AmountCents: 1499}, now)
	got := stats.Snapshot(now)
	if got.AverageLatency != 0 || got.Duration != 0 || got.Throughput != 0 || got.Count != 1 {
		t.Fatalf("zero duration or future timestamp: %+v", got)
	}
}
