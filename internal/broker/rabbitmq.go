package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type rabbitConnection struct {
	conn    *amqp.Connection
	channel *amqp.Channel
	socket  net.Conn
	timeout time.Duration
}

func openRabbit(ctx context.Context, c Config) (*rabbitConnection, error) {
	if _, err := amqp.ParseURI(c.RabbitURL); err != nil {
		// ParseURI errors can include credentials. Never return the original error.
		return nil, errors.New("invalid RABBITMQ_URL")
	}
	r := &rabbitConnection{timeout: c.Timeout}
	setupCtx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	conn, err := amqp.DialConfig(c.RabbitURL, amqp.Config{
		Heartbeat: 10 * time.Second,
		Dial: func(network, address string) (net.Conn, error) {
			socket, err := (&net.Dialer{}).DialContext(setupCtx, network, address)
			if err == nil {
				r.socket = socket
				deadline, _ := setupCtx.Deadline()
				err = socket.SetDeadline(deadline)
				if err != nil {
					_ = socket.Close()
				}
			}
			return socket, err
		},
	})
	if err != nil {
		return nil, fmt.Errorf("connect RabbitMQ: %w", err)
	}
	r.conn = conn
	// The AMQP handshake clears the socket deadline. Bound topology setup too.
	deadline, _ := setupCtx.Deadline()
	if err := r.socket.SetDeadline(deadline); err != nil {
		_ = r.Close()
		return nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = r.Close()
		return nil, fmt.Errorf("open RabbitMQ channel: %w", err)
	}
	r.channel = ch
	if _, err := ch.QueueDeclare(c.Queue, true, false, false, false, nil); err != nil {
		_ = r.Close()
		return nil, fmt.Errorf("declare durable queue: %w", err)
	}
	return r, nil
}

func (r *rabbitConnection) Close() error {
	err := r.conn.CloseDeadline(time.Now().Add(r.timeout))
	if errors.Is(err, amqp.ErrClosed) {
		return nil
	}
	return err
}

// AMQP writes do not obey context cancellation mid-write. A socket deadline
// bounds them; waiting for the publisher confirm is context-aware.
func (r *rabbitConnection) writeDeadline(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d := time.Now().Add(r.timeout)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(d) {
		d = deadline
	}
	return r.socket.SetWriteDeadline(d)
}

type rabbitPublisher struct {
	*rabbitConnection
	queue   string
	returns <-chan amqp.Return
}

func newRabbitPublisher(ctx context.Context, c Config) (*rabbitPublisher, error) {
	r, err := openRabbit(ctx, c)
	if err != nil {
		return nil, err
	}
	if err := r.channel.Confirm(false); err != nil {
		_ = r.Close()
		return nil, fmt.Errorf("enable publisher confirms: %w", err)
	}
	p := &rabbitPublisher{rabbitConnection: r, queue: c.Queue, returns: r.channel.NotifyReturn(make(chan amqp.Return, 1))}
	if err := r.socket.SetDeadline(time.Time{}); err != nil {
		_ = r.Close()
		return nil, err
	}
	return p, nil
}

func (p *rabbitPublisher) Publish(ctx context.Context, key string, body []byte) error {
	if err := p.writeDeadline(ctx); err != nil {
		return err
	}
	defer p.socket.SetWriteDeadline(time.Time{})
	confirmation, err := p.channel.PublishWithDeferredConfirmWithContext(ctx, "", p.queue, true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent,
		MessageId: key, Body: body,
	})
	if err != nil {
		return fmt.Errorf("publish RabbitMQ: %w", err)
	}
	if confirmation == nil {
		return errors.New("publisher confirms are not enabled")
	}
	confirmed, err := confirmation.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait for publisher confirm (delivery outcome unknown): %w", err)
	}
	if !confirmed {
		return errors.New("RabbitMQ rejected publication")
	}
	// Mandatory returns precede publisher confirms on the same channel.
	select {
	case returned, ok := <-p.returns:
		if !ok {
			return errors.New("RabbitMQ return channel closed")
		}
		return fmt.Errorf("unroutable publication: code=%d", returned.ReplyCode)
	default:
		return nil
	}
}

type rabbitReceiver struct {
	*rabbitConnection
	deliveries <-chan amqp.Delivery
}

func newRabbitReceiver(ctx context.Context, c Config) (*rabbitReceiver, error) {
	r, err := openRabbit(ctx, c)
	if err != nil {
		return nil, err
	}
	if err := r.channel.Qos(1, 0, false); err != nil {
		_ = r.Close()
		return nil, fmt.Errorf("set prefetch: %w", err)
	}
	// The subscription lives until Close. Closing the connection requeues any
	// delivery whose Handler/ACK did not finish, including on Ctrl+C.
	deliveries, err := r.channel.Consume(c.Queue, "", false, false, false, false, nil)
	if err != nil {
		_ = r.Close()
		return nil, fmt.Errorf("subscribe RabbitMQ: %w", err)
	}
	if err := r.socket.SetDeadline(time.Time{}); err != nil {
		_ = r.Close()
		return nil, err
	}
	return &rabbitReceiver{rabbitConnection: r, deliveries: deliveries}, nil
}

func (r *rabbitReceiver) Receive(ctx context.Context) (Delivery, error) {
	select {
	case <-ctx.Done():
		return Delivery{}, ctx.Err()
	case m, ok := <-r.deliveries:
		if !ok {
			return Delivery{}, errors.New("RabbitMQ delivery channel closed")
		}
		return Delivery{
			Body: m.Body,
			Info: fmt.Sprintf("delivery_tag=%d redelivered=%t", m.DeliveryTag, m.Redelivered),
			Ack: func(ctx context.Context) error {
				if err := r.writeDeadline(ctx); err != nil {
					return err
				}
				defer r.socket.SetWriteDeadline(time.Time{})
				return m.Ack(false)
			},
		}, nil
	}
}
