package amqp

import (
	"context"
	"errors"
	"fmt"
	"sync"

	wire "github.com/Azure/go-amqp"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/soyacen/txrelay"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

var errProducerClosed = errors.New("txrelay amqp: producer is closed")

// Producer publishes to a single AMQP address and reopens its link after a transport failure.
type Producer struct {
	cfg    Config
	mu     sync.Mutex
	link   *publisherLink
	closed bool
}

type publisherLink struct {
	conn   *wire.Conn
	sender *wire.Sender
}

// NewProducer validates a fixed destination. The first send opens the connection.
func NewProducer(cfg Config) (*Producer, error) {
	cfg, err := cfg.validate()
	if err != nil {
		return nil, err
	}
	return &Producer{cfg: cfg}, nil
}

// Outbox binds the producer to a txrelay Outbox worker.
func (p *Producer) Outbox() txrelay.HandleFunc {
	return func(ctx context.Context, delivery txrelay.Delivery) error {
		return p.Send(ctx, delivery.Position.Key, delivery.Event)
	}
}

// Send waits for the broker to accept the message.
func (p *Producer) Send(ctx context.Context, key []byte, event *cloudevents.Event) error {
	ctx, span := otel.Tracer(tracerName).Start(ctx, "txrelay.outbox.publish")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", p.cfg.Address))
	ctx, cancel := context.WithTimeout(ctx, p.cfg.MessageTimeout)
	defer cancel()
	msg, err := encode(ctx, key, event)
	if err != nil {
		return err
	}
	link, err := p.open(ctx)
	if err != nil {
		return err
	}
	receipt, err := link.sender.SendWithReceipt(ctx, msg, nil)
	if err != nil {
		p.discardBrokenLink(link, err)
		return fmt.Errorf("send AMQP message: %w", err)
	}
	state, err := receipt.Wait(ctx)
	if err != nil {
		p.discardBrokenLink(link, err)
		return fmt.Errorf("wait for AMQP settlement: %w", err)
	}
	return accepted(state)
}

func accepted(state wire.DeliveryState) error {
	switch state := state.(type) {
	case *wire.StateAccepted:
		return nil
	case *wire.StateRejected:
		if state.Error != nil {
			return fmt.Errorf("AMQP broker rejected message: %w", state.Error)
		}
		return errors.New("AMQP broker rejected message")
	default:
		return fmt.Errorf("AMQP broker did not accept message (outcome %T)", state)
	}
}

func (p *Producer) open(ctx context.Context) (*publisherLink, error) {
	p.mu.Lock()
	existing, closed := p.link, p.closed
	p.mu.Unlock()
	if closed {
		return nil, errProducerClosed
	}
	if existing != nil {
		return existing, nil
	}

	ctx, cancel := context.WithTimeout(ctx, p.cfg.ConnectTimeout)
	defer cancel()
	conn, session, err := p.cfg.connect(ctx)
	if err != nil {
		return nil, err
	}
	sender, err := session.NewSender(ctx, p.cfg.Address, &wire.SenderOptions{
		SettlementMode:              wire.SenderSettleModeUnsettled.Ptr(),
		RequestedReceiverSettleMode: wire.ReceiverSettleModeFirst.Ptr(),
	})
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("attach AMQP sender: %w", err)
	}

	p.mu.Lock()
	if p.link == nil && !p.closed {
		link := &publisherLink{conn: conn, sender: sender}
		p.link = link
		p.mu.Unlock()
		return link, nil
	}
	existing, closed = p.link, p.closed
	p.mu.Unlock()
	_ = conn.Close()
	if closed {
		return nil, errProducerClosed
	}
	return existing, nil
}

func (p *Producer) discardBrokenLink(link *publisherLink, err error) {
	var linkErr *wire.LinkError
	var sessionErr *wire.SessionError
	var connErr *wire.ConnError
	if !errors.As(err, &linkErr) && !errors.As(err, &sessionErr) && !errors.As(err, &connErr) {
		select {
		case <-link.conn.Done():
		default:
			return
		}
	}
	p.mu.Lock()
	if p.link != link {
		p.mu.Unlock()
		return
	}
	p.link = nil
	p.mu.Unlock()
	_ = link.conn.Close()
}

// Close releases the connection and prevents new sends.
func (p *Producer) Close() error {
	p.mu.Lock()
	link := p.link
	p.link, p.closed = nil, true
	p.mu.Unlock()
	if link != nil {
		return link.conn.Close()
	}
	return nil
}
