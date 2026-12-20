package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/podushkina/go-broker-comparison/internal/broker"
	"github.com/podushkina/go-broker-comparison/internal/consumer"
	"github.com/podushkina/go-broker-comparison/internal/event"
	"github.com/podushkina/go-broker-comparison/internal/observation"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(logger); err != nil {
		logger.Error("consumer stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) (runErr error) {
	var cfg broker.Config
	cfg.Flags(flag.CommandLine)
	count := flag.Int("count", 1000, "messages to acknowledge; 0 means run until Ctrl+C")
	idleTimeout := flag.Duration("idle-timeout", 0, "maximum wait for each message; 0 disables")
	beforeAckDelay := flag.Duration("before-ack-delay", 0, "experiment: pause after Handler, before ACK/commit")
	verbose := flag.Bool("verbose", false, "log every handled and acknowledged message")
	metrics := flag.String("metrics", "", "CSV output path")
	flag.Parse()
	if flag.NArg() != 0 || *count < 0 || *idleTimeout < 0 || *beforeAckDelay < 0 {
		return errors.New("count and durations must be non-negative; positional arguments are not supported")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	obs, err := observation.Open(*metrics, []string{"id", "run_id", "created_ns", "received_ns", "ack_ns", "delivery"})
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, obs.Close()) }()
	receiver, err := broker.OpenReceiver(ctx, cfg)
	if err != nil {
		return err
	}
	stats := &consumer.Stats{}
	handler := &consumer.Handler{}
	service := consumer.Service{
		Receiver: receiver, Handler: handler, Stats: stats, Logger: logger,
		Count: *count, AckTimeout: cfg.Timeout, IdleTimeout: *idleTimeout,
		BeforeAckDelay: *beforeAckDelay, Verbose: *verbose,
		OnProcessed: func(order event.OrderCreated, received, acked time.Time, info string) error {
			return obs.Write(order.ID, order.RunID, observation.NS(order.CreatedAt), observation.NS(received), observation.NS(acked), info)
		},
	}
	logger.Info("consumer started", "broker", cfg.Broker, "count", *count, "group", cfg.Group)
	err = service.Run(ctx)
	summary := stats.Snapshot(time.Now())
	logger.Info("consumer summary", "broker", cfg.Broker,
		"processed", summary.Count, "amount_cents", summary.AmountCents,
		"duration", summary.Duration, "throughput_msg_s", summary.Throughput,
		"average_receive_latency", summary.AverageLatency)
	for runID, totals := range handler.Stats.Snapshot() {
		logger.Info("handler summary", "run_id", runID,
			"handled", totals.Count, "amount_cents", totals.AmountCents)
	}
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		logger.Info("shutdown requested; pending delivery remains unacknowledged")
		return nil
	}
	return err
}
