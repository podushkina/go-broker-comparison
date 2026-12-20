package consumer

import (
	"context"

	"github.com/podushkina/go-broker-comparison/internal/event"
)

// Handler contains only business logic and knows nothing about broker ACKs.
// Its zero value is ready to use by a sequential Consumer Service.
type Handler struct {
	Stats BusinessStats
}

func (h *Handler) Handle(ctx context.Context, body []byte) (event.OrderCreated, error) {
	if err := ctx.Err(); err != nil {
		return event.OrderCreated{}, err
	}
	order, err := event.Decode(body)
	if err != nil {
		return order, err
	}
	if err := ctx.Err(); err != nil {
		return event.OrderCreated{}, err
	}
	h.Stats.record(order)
	return order, nil
}
