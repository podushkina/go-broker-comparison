// Package broker owns transport connections and delivery acknowledgements.
package broker

import (
	"context"
	"errors"
	"flag"
	"os"
	"strings"
	"time"
)

type Publisher interface {
	// Publish returns nil only after the broker confirms acceptance.
	Publish(ctx context.Context, key string, body []byte) error
	Close() error
}

type Delivery struct {
	Body []byte
	Info string
	Ack  func(context.Context) error
}

type Receiver interface {
	Receive(context.Context) (Delivery, error)
	Close() error
}

type Config struct {
	Broker       string
	KafkaAddress string
	Topic        string
	Group        string
	RabbitURL    string
	Queue        string
	Timeout      time.Duration
}

func (c *Config) Flags(fs *flag.FlagSet) {
	fs.StringVar(&c.Broker, "broker", "kafka", "kafka or rabbitmq")
	fs.StringVar(&c.KafkaAddress, "kafka-address", "localhost:9092", "Kafka bootstrap address")
	fs.StringVar(&c.Topic, "topic", "orders", "Kafka topic (create with make up)")
	fs.StringVar(&c.Group, "group", "orders-consumer", "Kafka consumer group")
	c.RabbitURL = os.Getenv("RABBITMQ_URL")
	if c.RabbitURL == "" {
		// AMQP defaults to the built-in local guest account. No credentials in logs.
		c.RabbitURL = "amqp://localhost:5672/"
	}
	fs.StringVar(&c.Queue, "queue", "orders", "durable RabbitMQ queue")
	fs.DurationVar(&c.Timeout, "operation-timeout", 10*time.Second, "publish/ack/connect timeout")
}

func (c Config) Validate() error {
	if c.Broker != "kafka" && c.Broker != "rabbitmq" {
		return errors.New("broker must be kafka or rabbitmq")
	}
	if c.Timeout <= 0 {
		return errors.New("operation-timeout must be positive")
	}
	if c.Broker == "kafka" && (strings.TrimSpace(c.KafkaAddress) == "" || strings.TrimSpace(c.Topic) == "" || strings.TrimSpace(c.Group) == "") {
		return errors.New("kafka-address, topic and group must not be empty")
	}
	if c.Broker == "rabbitmq" && strings.TrimSpace(c.Queue) == "" {
		return errors.New("queue must not be empty")
	}
	return nil
}

func OpenPublisher(ctx context.Context, c Config) (Publisher, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if c.Broker == "kafka" {
		return newKafkaPublisher(c), nil
	}
	return newRabbitPublisher(ctx, c)
}

func OpenReceiver(ctx context.Context, c Config) (Receiver, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if c.Broker == "kafka" {
		return newKafkaReceiver(c), nil
	}
	return newRabbitReceiver(ctx, c)
}
