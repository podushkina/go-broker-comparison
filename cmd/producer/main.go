package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/podushkina/go-broker-comparison/internal/broker"
	"github.com/podushkina/go-broker-comparison/internal/event"
	"github.com/podushkina/go-broker-comparison/internal/observation"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(logger); err != nil {
		logger.Error("producer stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) (runErr error) {
	var cfg broker.Config
	cfg.Flags(flag.CommandLine)
	count := flag.Int("count", 1000, "number of messages (positive)")
	runID := flag.String("run-id", "", "experiment ID (random if omitted)")
	rate := flag.Int("rate", 0, "target messages per second; 0 = unlimited")
	padding := flag.Int("padding", 0, "number of ASCII padding bytes")
	metrics := flag.String("metrics", "", "CSV output path")
	flag.Parse()
	if flag.NArg() != 0 || *count <= 0 || *rate < 0 || *rate > 1000000 || *padding < 0 || *padding > 1000000 {
		return errors.New("count must be positive, rate and padding must be within 0..1000000; no positional arguments")
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	if *runID == "" {
		var err error
		*runID, err = event.NewID("experiment-")
		if err != nil {
			return err
		}
	}
	if strings.TrimSpace(*runID) == "" {
		return errors.New("run-id must not be whitespace")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	publisher, err := broker.OpenPublisher(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, publisher.Close()) }()
	logger.Info("producer started", "broker", cfg.Broker, "count", *count, "run_id", *runID)
	obs, err := observation.Open(*metrics, []string{"id", "run_id", "created_ns", "sent_ns", "confirmed_ns", "bytes", "status"})
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, obs.Close()) }()
	confirmed, bytesSent := 0, 0
	startedAt := time.Now()
	defer func() {
		elapsed := time.Since(startedAt)
		throughput := 0.0
		if elapsed > 0 {
			throughput = float64(confirmed) / elapsed.Seconds()
		}
		logger.Info("producer summary", "broker", cfg.Broker, "run_id", *runID,
			"confirmed", confirmed, "payload_bytes", bytesSent, "duration", elapsed,
			"throughput_msg_s", throughput)
	}()
	for i := 0; i < *count; i++ {
		if ctx.Err() != nil {
			logger.Info("shutdown requested")
			return nil
		}
		if *rate > 0 {
			target := startedAt.Add(time.Duration(i) * time.Second / time.Duration(*rate))
			if d := time.Until(target); d > 0 {
				timer := time.NewTimer(d)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
			}
		}
		order, err := event.New(*runID, 1499)
		if err != nil {
			return err
		}
		order.Padding = strings.Repeat("x", *padding)
		order.CreatedAt = time.Now().UTC()
		body, err := json.Marshal(order)
		if err != nil {
			return fmt.Errorf("encode order: %w", err)
		}
		publishCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
		sentAt := time.Now()
		err = publisher.Publish(publishCtx, order.ID, body)
		confirmedAt := time.Now()
		cancel()
		status := "confirmed"
		if err != nil {
			status = "error_or_unknown"
		}
		if writeErr := obs.Write(order.ID, order.RunID, observation.NS(order.CreatedAt), observation.NS(sentAt), observation.NS(confirmedAt), strconv.Itoa(len(body)), status); writeErr != nil {
			return errors.Join(err, writeErr)
		}
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, context.Canceled) {
				logger.Info("shutdown requested; last publication may have reached broker")
				return nil
			}
			return fmt.Errorf("publish order %s (delivery outcome may be unknown): %w", order.ID, err)
		}
		confirmed++
		bytesSent += len(body)
	}
	return nil
}
