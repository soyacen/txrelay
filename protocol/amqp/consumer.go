package amqp

import (
	"context"
	"errors"
	"fmt"
	"time"

	wire "github.com/Azure/go-amqp"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/soyacen/txrelay"
	"github.com/soyacen/txrelay/internal/cewire"
	ceamqp "github.com/soyacen/txrelay/protocol/amqp/internal/cloudeventsamqp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
)

// Consumer receives from one AMQP address and commits receipts to an Inbox.
type Consumer struct {
	cfg      Config
	receiver txrelay.Receiver
}

// NewConsumer binds a consumer address to a durable receiver.
func NewConsumer(cfg Config, receiver txrelay.Receiver) (*Consumer, error) {
	cfg, err := cfg.validate()
	if err != nil {
		return nil, err
	}
	if receiver.Store == nil || receiver.Handlers == nil {
		return nil, errors.New("txrelay amqp: consumer requires an inbox and registry")
	}
	return &Consumer{cfg: cfg, receiver: receiver}, nil
}

// Run reconnects on transient failures until ctx is canceled.
func (c *Consumer) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		err := c.run(ctx)
		if ctx.Err() != nil {
			return nil
		}
		c.cfg.Logger.WarnContext(ctx, "txrelay AMQP consumer restarting", "destination", c.cfg.Address, "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(reconnectDelay):
		}
	}
	return nil
}

func (c *Consumer) run(ctx context.Context) error {
	connectCtx, cancel := context.WithTimeout(ctx, c.cfg.ConnectTimeout)
	conn, session, err := c.cfg.connect(connectCtx)
	if err != nil {
		cancel()
		return err
	}
	defer conn.Close()
	receiver, err := session.NewReceiver(connectCtx, c.cfg.Address, &wire.ReceiverOptions{
		Credit:                    1,
		RequestedSenderSettleMode: wire.SenderSettleModeUnsettled.Ptr(),
		SettlementMode:            wire.ReceiverSettleModeFirst.Ptr(),
	})
	cancel()
	if err != nil {
		return fmt.Errorf("attach AMQP receiver: %w", err)
	}

	for ctx.Err() == nil {
		msg, err := receiver.Receive(ctx, nil)
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
		if err := c.receive(ctx, receiver, msg); err != nil {
			return err
		}
	}
	return nil
}

type settlements interface {
	AcceptMessage(context.Context, *wire.Message) error
	ReleaseMessage(context.Context, *wire.Message) error
}

func (c *Consumer) receive(ctx context.Context, receiver settlements, msg *wire.Message) error {
	workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.MessageTimeout)
	defer cancel()

	carrier := propagation.MapCarrier{}
	for key, value := range msg.ApplicationProperties {
		if value, ok := value.(string); ok {
			carrier.Set(key, value)
		}
	}
	workCtx = propagation.TraceContext{}.Extract(workCtx, carrier)
	workCtx = otel.GetTextMapPropagator().Extract(workCtx, carrier)
	workCtx, span := otel.Tracer(tracerName).Start(workCtx, "txrelay.inbox.receive")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", c.cfg.Address))
	traceContext := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(workCtx, traceContext)

	raw, present := msg.ApplicationProperties[orderingKey]
	key, binary := raw.([]byte)
	var event *cloudevents.Event
	if !present || (binary && len(key) > 0 && len(key) <= 512) {
		event = decodeEvent(workCtx, msg)
	} else {
		// A malformed key must not let a keyed event bypass ordering.
		key = nil
	}
	position := txrelay.Position{Protocol: "amqp", Destination: c.cfg.Address, Key: key, Trace: traceContext}

	persistErr := c.receiver.Receive(workCtx, position, event)
	settleCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), settlementTimeout)
	defer stop()
	if persistErr != nil {
		return errors.Join(persistErr, receiver.ReleaseMessage(settleCtx, msg))
	}
	if err := receiver.AcceptMessage(settleCtx, msg); err != nil {
		return fmt.Errorf("confirm AMQP delivery: %w", err)
	}
	return nil
}

// The binding only reads Data sections. Adapt byte and string Value bodies
// without changing the original delivery used for settlement.
func decodeEvent(ctx context.Context, msg *wire.Message) *cloudevents.Event {
	if msg.Sequence != nil {
		return nil
	}
	if msg.Value != nil {
		if msg.Data != nil {
			return nil
		}
		var data []byte
		switch value := msg.Value.(type) {
		case []byte:
			data = value
		case string:
			data = []byte(value)
		default:
			return nil
		}
		msg = &wire.Message{Properties: msg.Properties, ApplicationProperties: msg.ApplicationProperties, Data: [][]byte{data}}
	}
	return cewire.Decode(ctx, ceamqp.NewMessage(msg, nil))
}
