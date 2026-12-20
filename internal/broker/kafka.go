package broker

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

type kafkaPublisher struct{ writer *kafka.Writer }

func newKafkaPublisher(c Config) *kafkaPublisher {
	return &kafkaPublisher{writer: &kafka.Writer{
		Addr: kafka.TCP(c.KafkaAddress), Topic: c.Topic,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
		Async: false, BatchSize: 1, MaxAttempts: 1,
		ReadTimeout: c.Timeout, WriteTimeout: c.Timeout,
		Transport: &kafka.Transport{DialTimeout: c.Timeout},
	}}
}

func (p *kafkaPublisher) Publish(ctx context.Context, key string, body []byte) error {
	return p.writer.WriteMessages(ctx, kafka.Message{Key: []byte(key), Value: body})
}

func (p *kafkaPublisher) Close() error {
	err := p.writer.Close()
	p.writer.Transport.(*kafka.Transport).CloseIdleConnections()
	return err
}

type kafkaReceiver struct{ reader *kafka.Reader }

func newKafkaReceiver(c Config) *kafkaReceiver {
	return &kafkaReceiver{reader: kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{c.KafkaAddress}, Topic: c.Topic, GroupID: c.Group,
		StartOffset: kafka.FirstOffset, CommitInterval: 0,
		MinBytes: 1, MaxBytes: 10e6, MaxWait: 100 * time.Millisecond,
		QueueCapacity: 1, Dialer: &kafka.Dialer{Timeout: c.Timeout},
	})}
}

func (r *kafkaReceiver) Receive(ctx context.Context) (Delivery, error) {
	m, err := r.reader.FetchMessage(ctx)
	if err != nil {
		return Delivery{}, err
	}
	return Delivery{
		Body: m.Value,
		Info: fmt.Sprintf("topic=%s partition=%d offset=%d", m.Topic, m.Partition, m.Offset),
		Ack: func(ctx context.Context) error {
			return r.reader.CommitMessages(ctx, m)
		},
	}, nil
}

func (r *kafkaReceiver) Close() error { return r.reader.Close() }
