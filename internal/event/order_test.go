package event

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestOrderRoundTripAndUniqueIDs(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 100; i++ {
		order, err := New("same-run", 1499)
		if err != nil {
			t.Fatal(err)
		}
		if seen[order.ID] || !strings.HasPrefix(order.ID, "order-") {
			t.Fatalf("invalid or duplicate ID: %q", order.ID)
		}
		seen[order.ID] = true
		body, err := json.Marshal(order)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := Decode(body)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(order, decoded) {
			t.Fatalf("round trip: got %+v, want %+v", decoded, order)
		}
	}
}

func TestDecodeRejectsInvalidEnvelope(t *testing.T) {
	for _, body := range []string{
		`{`, `null`, `{}`, `{"run_id":"run"}`,
		`{"id":"order-42","run_id":" ","created_at":"2026-11-07T12:00:00Z","amount_cents":1499}`,
		`{"id":"order-42","run_id":"run","created_at":"not-a-time","amount_cents":1499}`,
		`{"id":"order-42","run_id":"run","created_at":"2026-11-07T12:00:00Z","amount_cents":1.5}`,
		`{"id":"order-42","run_id":"run","created_at":"2026-11-07T12:00:00Z","amount_cents":1499} {}`,
	} {
		t.Run(body, func(t *testing.T) {
			if _, err := Decode([]byte(body)); err == nil {
				t.Fatal("expected envelope error")
			}
		})
	}
}

func TestNewRejectsInvalidInput(t *testing.T) {
	for _, tc := range []struct {
		name   string
		runID  string
		amount int64
	}{
		{"blank run ID", "  ", 1499},
		{"zero amount", "run", 0},
		{"negative amount", "run", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.runID, tc.amount); err == nil {
				t.Fatal("expected error for invalid event")
			}
		})
	}
}

func TestOrderValidate(t *testing.T) {
	valid := OrderCreated{ID: "order-42", RunID: "run", CreatedAt: time.Now().UTC(), AmountCents: 1}
	for _, tc := range []struct {
		name      string
		change    func(*OrderCreated)
		wantError string
	}{
		{"valid", func(*OrderCreated) {}, ""},
		{"empty ID", func(o *OrderCreated) { o.ID = "" }, "id is required"},
		{"whitespace ID", func(o *OrderCreated) { o.ID = " \t\n" }, "id is required"},
		{"missing run ID", func(o *OrderCreated) { o.RunID = "" }, "run_id is required"},
		{"whitespace run ID", func(o *OrderCreated) { o.RunID = " \t\n" }, "run_id is required"},
		{"missing timestamp", func(o *OrderCreated) { o.CreatedAt = time.Time{} }, "created_at is required"},
		{"zero amount", func(o *OrderCreated) { o.AmountCents = 0 }, "amount_cents must be positive"},
		{"negative amount", func(o *OrderCreated) { o.AmountCents = -1 }, "amount_cents must be positive"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			order := valid
			tc.change(&order)
			err := order.Validate()
			if tc.wantError == "" {
				if err != nil {
					t.Fatalf("valid order: %v", err)
				}
			} else if err == nil || err.Error() != tc.wantError {
				t.Fatalf("got %v, want %q", err, tc.wantError)
			}
		})
	}
}
