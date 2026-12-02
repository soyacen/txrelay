package nats_jetstream

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/soyacen/txrelay"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

var errProducerClosed = errors.New("txrelay JetStream: producer is closed")

// ProducerConfig binds a publisher to a subject on an expected stream.
type ProducerConfig struct {
	Config
	Stream  string
	Subject string
}

// Producer publishes to JetStream and waits for a persistence acknowledgement.
type Producer struct {
	cfg    ProducerConfig
	mu     sync.Mutex
	conn   *nats.Conn
	js     jetstream.JetStream
	closed bool
}

// NewProducer validates a fixed stream and subject. The first send connects to NATS.
func NewProducer(cfg ProducerConfig) (*Producer, error) {
	config, err := cfg.Config.validate()
	if err != nil {
		return nil, err
	}
	cfg.Config = config
	if !validName(cfg.Stream) || cfg.Subject == "" || strings.ContainsAny(cfg.Subject, "*> \t\r\n") ||
		strings.HasPrefix(cfg.Subject, ".") || strings.HasSuffix(cfg.Subject, ".") || strings.Contains(cfg.Subject, "..") {
		return nil, errors.New("txrelay JetStream: expected a stream and concrete publish subject")
	}
	return &Producer{cfg: cfg}, nil
}

// Outbox binds this producer to a txrelay Outbox worker.
func (p *Producer) Outbox() txrelay.HandleFunc {
	return func(ctx context.Context, delivery txrelay.Delivery) error {
		return p.Send(ctx, delivery.Position.Key, delivery.Event)
	}
}

// Send waits for JetStream to confirm persistence in the configured stream.
func (p *Producer) Send(ctx context.Context, key []byte, event *cloudevents.Event) error {
	ctx, span := otel.Tracer(tracerName).Start(ctx, "txrelay.outbox.publish")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", p.cfg.Subject))
	ctx, cancel := context.WithTimeout(ctx, p.cfg.MessageTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	msg, err := encode(ctx, p.cfg.Subject, key, event)
	if err != nil {
		return err
	}
	js, err := p.open()
	if err != nil {
		return err
	}
	ack, err := js.PublishMsg(ctx, msg, jetstream.WithExpectStream(p.cfg.Stream))
	if err != nil {
		return fmt.Errorf("publish JetStream message: %w", err)
	}
	if ack == nil || ack.Stream != p.cfg.Stream || ack.Sequence == 0 {
		return errors.New("txrelay JetStream: invalid publish acknowledgement")
	}
	return nil
}

func (p *Producer) open() (jetstream.JetStream, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, errProducerClosed
	}
	if p.conn != nil && !p.conn.IsClosed() {
		js := p.js
		p.mu.Unlock()
		return js, nil
	}
	p.mu.Unlock()

	conn, js, err := p.cfg.connect()
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	if !p.closed && (p.conn == nil || p.conn.IsClosed()) {
		p.conn, p.js = conn, js
		p.mu.Unlock()
		return js, nil
	}
	existing, closed := p.js, p.closed
	p.mu.Unlock()
	conn.Close()
	if closed {
		return nil, errProducerClosed
	}
	return existing, nil
}

// Close releases the connection and prevents new sends.
func (p *Producer) Close() error {
	p.mu.Lock()
	conn := p.conn
	p.conn, p.js, p.closed = nil, nil, true
	p.mu.Unlock()
	if conn != nil {
		conn.Close()
	}
	return nil
}
