package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/podushkina/go-broker-comparison/internal/broker"
	"github.com/podushkina/go-broker-comparison/internal/event"
)

type MessageHandler interface {
	Handle(context.Context, []byte) (event.OrderCreated, error)
}

type Service struct {
	Receiver       broker.Receiver
	Handler        MessageHandler
	Stats          *Stats
	Logger         *slog.Logger
	Count          int
	AckTimeout     time.Duration
	IdleTimeout    time.Duration
	BeforeAckDelay time.Duration
	Verbose        bool
	OnProcessed    func(event.OrderCreated, time.Time, time.Time, string) error
}

// Run owns and closes Receiver. Failure stops processing immediately, so Kafka
// can never commit a later offset past a failed message in this partition.
func (s *Service) Run(ctx context.Context) (runErr error) {
	defer func() {
		if err := s.Receiver.Close(); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("close receiver: %w", err))
		}
	}()
	defer func() { s.Stats.Finish(time.Now()) }()
	for processed := 0; s.Count == 0 || processed < s.Count; processed++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		readCtx := ctx
		cancel := func() {}
		if s.IdleTimeout > 0 {
			readCtx, cancel = context.WithTimeout(ctx, s.IdleTimeout)
		}
		message, err := s.Receiver.Receive(readCtx)
		cancel()
		if err != nil {
			return fmt.Errorf("receive: %w", err)
		}
		receivedAt := time.Now()
		s.Stats.Start(receivedAt)
		order, err := s.Handler.Handle(ctx, message.Body)
		if err != nil {
			s.Logger.Error("handler failed; delivery remains unacknowledged", "delivery", message.Info)
			return fmt.Errorf("handle: %w", err)
		}
		if s.Verbose || s.BeforeAckDelay > 0 {
			s.Logger.Info("handled; before acknowledgement", "id", order.ID, "run_id", order.RunID, "delivery", message.Info)
		}
		if s.BeforeAckDelay > 0 {
			timer := time.NewTimer(s.BeforeAckDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		ackCtx, cancelAck := context.WithTimeout(ctx, s.AckTimeout)
		err = message.Ack(ackCtx)
		cancelAck()
		if err != nil {
			return fmt.Errorf("acknowledge (delivery may repeat): %w", err)
		}
		s.Stats.Record(order, receivedAt)
		if s.OnProcessed != nil {
			if err := s.OnProcessed(order, receivedAt, time.Now(), message.Info); err != nil {
				return fmt.Errorf("record observation: %w", err)
			}
		}
		if s.Verbose {
			s.Logger.Info("acknowledged", "id", order.ID, "delivery", message.Info)
		}
	}
	return nil
}
