package consumer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/podushkina/go-broker-comparison/internal/broker"
	"github.com/podushkina/go-broker-comparison/internal/event"
)

type fakeReceiver struct {
	reads, acks, closes int
	ackErr              error
	readErr             error
	bodies              [][]byte
}

func (r *fakeReceiver) Receive(context.Context) (broker.Delivery, error) {
	r.reads++
	var body []byte
	if r.reads <= len(r.bodies) {
		body = r.bodies[r.reads-1]
	}
	return broker.Delivery{
		Body: body,
		Ack:  func(context.Context) error { r.acks++; return r.ackErr },
	}, r.readErr
}

func TestServiceWithValidatingHandler(t *testing.T) {
	valid := []byte(`{"id":"order-42","run_id":"run-1","created_at":"2026-11-07T12:00:00Z","amount_cents":1499}`)
	invalidAmount := []byte(`{"id":"order-43","run_id":"run-1","created_at":"2026-11-07T12:00:00Z","amount_cents":0}`)
	invalidID := []byte(`{"id":" ","run_id":"run-1","created_at":"2026-11-07T12:00:00Z","amount_cents":1499}`)
	for _, tc := range []struct {
		name                   string
		bodies                 [][]byte
		ackErr                 error
		wantReads, wantAcks    int
		wantHandled, wantCount int64
		wantErr                bool
	}{
		{name: "valid", bodies: [][]byte{valid}, wantReads: 1, wantAcks: 1, wantHandled: 1, wantCount: 1},
		{name: "invalid ID", bodies: [][]byte{invalidID, valid}, wantReads: 1, wantErr: true},
		{name: "invalid amount after valid order", bodies: [][]byte{valid, invalidAmount, valid}, wantReads: 2, wantAcks: 1, wantHandled: 1, wantCount: 1, wantErr: true},
		{name: "ACK fails after business update", bodies: [][]byte{valid}, ackErr: errors.New("ACK failed"), wantReads: 1, wantAcks: 1, wantHandled: 1, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &fakeReceiver{bodies: tc.bodies, ackErr: tc.ackErr}
			handler := &Handler{}
			stats := &Stats{}
			svc := Service{
				Receiver: r, Handler: handler, Stats: stats,
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Count: len(tc.bodies), AckTimeout: time.Second,
			}
			err := svc.Run(context.Background())
			if (err != nil) != tc.wantErr {
				t.Fatalf("unexpected error: %v", err)
			}
			totals := handler.Stats.Snapshot()["run-1"]
			summary := stats.Snapshot(time.Now())
			if r.reads != tc.wantReads || r.acks != tc.wantAcks || r.closes != 1 ||
				totals.Count != tc.wantHandled || totals.AmountCents != tc.wantHandled*1499 ||
				summary.Count != tc.wantCount || summary.AmountCents != tc.wantCount*1499 {
				t.Fatalf("receiver=%+v business=%+v transport=%+v", r, totals, summary)
			}
		})
	}
}

func (r *fakeReceiver) Close() error { r.closes++; return nil }

type handlerFunc func(context.Context, []byte) (event.OrderCreated, error)

func (f handlerFunc) Handle(ctx context.Context, body []byte) (event.OrderCreated, error) {
	return f(ctx, body)
}

func TestServiceAcknowledgementBoundary(t *testing.T) {
	failure := errors.New("injected failure")
	for _, tc := range []struct {
		name                        string
		handlerErr, ackErr, readErr error
		wantReads, wantAcks         int
		wantCount                   int64
	}{
		{name: "success", wantReads: 2, wantAcks: 2, wantCount: 2},
		{name: "handler failure stops before ACK", handlerErr: failure, wantReads: 1},
		{name: "ACK failure stops before next offset", ackErr: failure, wantReads: 1, wantAcks: 1},
		{name: "receive failure", readErr: failure, wantReads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &fakeReceiver{ackErr: tc.ackErr, readErr: tc.readErr}
			stats := &Stats{}
			handlerCalls := 0
			svc := Service{Receiver: r, Stats: stats, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Count: 2, AckTimeout: time.Second}
			svc.Handler = handlerFunc(func(context.Context, []byte) (event.OrderCreated, error) {
				handlerCalls++
				if r.acks != handlerCalls-1 {
					t.Fatal("ACK occurred before Handler")
				}
				return event.OrderCreated{CreatedAt: time.Now(), AmountCents: 1499}, tc.handlerErr
			})
			err := svc.Run(context.Background())
			wantErr := tc.handlerErr != nil || tc.ackErr != nil || tc.readErr != nil
			if (err != nil) != wantErr || (wantErr && !errors.Is(err, failure)) {
				t.Fatalf("unexpected error: %v", err)
			}
			if r.reads != tc.wantReads || r.acks != tc.wantAcks || r.closes != 1 || stats.Snapshot(time.Now()).Count != tc.wantCount {
				t.Fatalf("reads=%d acks=%d closes=%d summary=%+v", r.reads, r.acks, r.closes, stats.Snapshot(time.Now()))
			}
		})
	}
}

func TestServiceCancellationBeforeAcknowledgement(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &fakeReceiver{}
	svc := Service{
		Receiver: r, Stats: &Stats{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Count: 0, AckTimeout: time.Second, BeforeAckDelay: time.Hour,
		Handler: handlerFunc(func(context.Context, []byte) (event.OrderCreated, error) {
			cancel()
			return event.OrderCreated{}, nil
		}),
	}
	if err := svc.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if r.acks != 0 || r.reads != 1 || r.closes != 1 {
		t.Fatalf("cancellation boundary: %+v", r)
	}
}
