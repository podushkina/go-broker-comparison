package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/podushkina/go-broker-comparison/internal/event"
)

func TestHandlerBusinessRules(t *testing.T) {
	valid := event.OrderCreated{ID: "order-42", RunID: "run-1", CreatedAt: time.Now().UTC(), AmountCents: 1499}
	for _, tc := range []struct {
		name   string
		change func(*event.OrderCreated)
	}{
		{"empty ID", func(o *event.OrderCreated) { o.ID = "" }},
		{"whitespace ID", func(o *event.OrderCreated) { o.ID = " \t\n" }},
		{"empty run ID", func(o *event.OrderCreated) { o.RunID = "" }},
		{"whitespace run ID", func(o *event.OrderCreated) { o.RunID = " \t\n" }},
		{"missing timestamp", func(o *event.OrderCreated) { o.CreatedAt = time.Time{} }},
		{"zero amount", func(o *event.OrderCreated) { o.AmountCents = 0 }},
		{"negative amount", func(o *event.OrderCreated) { o.AmountCents = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var handler Handler
			body, err := json.Marshal(valid)
			if err != nil {
				t.Fatal(err)
			}
			got, err := handler.Handle(context.Background(), body)
			if err != nil || got != valid {
				t.Fatalf("valid order: got %+v, error %v", got, err)
			}
			before := handler.Stats.Snapshot()
			invalid := valid
			tc.change(&invalid)
			body, err = json.Marshal(invalid)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handler.Handle(context.Background(), body); err == nil {
				t.Fatal("expected validation error")
			}
			if got := handler.Stats.Snapshot(); !reflect.DeepEqual(got, before) {
				t.Fatalf("invalid order changed stats: before=%+v after=%+v", before, got)
			}
		})
	}
}

func TestHandlerRejectsMalformedJSON(t *testing.T) {
	for _, body := range []string{
		`{`, `null`, `[]`, `{}`, `{"id":42}`,
		`{"id":"order-42","run_id":"run-1","created_at":"not-a-time","amount_cents":1499}`,
		`{"id":"order-42","run_id":"run-1","created_at":"2026-11-07T12:00:00Z","amount_cents":1.5}`,
	} {
		t.Run(body, func(t *testing.T) {
			var handler Handler
			if _, err := handler.Handle(context.Background(), []byte(body)); err == nil {
				t.Fatal("expected decoding or validation error")
			}
			if len(handler.Stats.Snapshot()) != 0 {
				t.Fatal("invalid JSON changed statistics")
			}
		})
	}
}

func TestHandlerStatsByRunAndRedelivery(t *testing.T) {
	var handler Handler
	for _, order := range []event.OrderCreated{
		{ID: "order-1", RunID: "run-1", CreatedAt: time.Now().UTC(), AmountCents: 1000},
		{ID: "order-2", RunID: "run-2", CreatedAt: time.Now().UTC(), AmountCents: 2000},
		{ID: "order-1", RunID: "run-1", CreatedAt: time.Now().UTC(), AmountCents: 1000},
	} {
		body, err := json.Marshal(order)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := handler.Handle(context.Background(), body); err != nil {
			t.Fatal(err)
		}
	}
	want := map[string]OrderTotals{
		"run-1": {Count: 2, AmountCents: 2000},
		"run-2": {Count: 1, AmountCents: 2000},
	}
	if got := handler.Stats.Snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	copy := handler.Stats.Snapshot()
	delete(copy, "run-1")
	if got := handler.Stats.Snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot mutation changed Handler statistics: %+v", got)
	}
}

func TestHandlerCancellationLeavesStatsUnchanged(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var handler Handler
	if _, err := handler.Handle(ctx, []byte(`{}`)); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if len(handler.Stats.Snapshot()) != 0 {
		t.Fatal("cancelled Handler changed statistics")
	}
}
