package event

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// OrderCreated is shared by both brokers. Monetary values are integer cents.
type OrderCreated struct {
	ID          string    `json:"id"`
	RunID       string    `json:"run_id"`
	CreatedAt   time.Time `json:"created_at"`
	AmountCents int64     `json:"amount_cents"`
	Padding     string    `json:"padding,omitempty"`
}

// NewID uses 128 random bits, independent of a user-supplied run ID.
func NewID(prefix string) (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate ID: %w", err)
	}
	return prefix + hex.EncodeToString(b[:]), nil
}

func New(runID string, amountCents int64) (OrderCreated, error) {
	id, err := NewID("order-")
	if err != nil {
		return OrderCreated{}, err
	}
	order := OrderCreated{ID: id, RunID: runID, CreatedAt: time.Now().UTC(), AmountCents: amountCents}
	if err := order.Validate(); err != nil {
		return OrderCreated{}, err
	}
	return order, nil
}

// Validate defines the business rules shared by Producer and Handler.
func (o OrderCreated) Validate() error {
	if strings.TrimSpace(o.ID) == "" {
		return errors.New("id is required")
	}
	if strings.TrimSpace(o.RunID) == "" {
		return errors.New("run_id is required")
	}
	if o.CreatedAt.IsZero() {
		return errors.New("created_at is required")
	}
	if o.AmountCents <= 0 {
		return errors.New("amount_cents must be positive")
	}
	return nil
}

// Decode parses JSON and validates the event before it can be processed.
func Decode(body []byte) (OrderCreated, error) {
	var order OrderCreated
	if err := json.Unmarshal(body, &order); err != nil {
		return order, fmt.Errorf("decode OrderCreated: %w", err)
	}
	if err := order.Validate(); err != nil {
		return order, fmt.Errorf("validate OrderCreated: %w", err)
	}
	return order, nil
}
