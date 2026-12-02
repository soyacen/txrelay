package nats_jetstream

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	cejetstream "github.com/cloudevents/sdk-go/protocol/nats_jetstream/v3"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/soyacen/txrelay"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
)

var errConsumerConfig = errors.New("txrelay JetStream: expected a durable pull consumer with explicit ack, MaxAckPending=1, and unlimited redelivery")

// ConsumerConfig identifies a preprovisioned durable pull consumer.
type ConsumerConfig struct {
	Config
	Stream  string
	Durable string
}

// Consumer persists deliveries to an Inbox before acknowledging them.
type Consumer struct {
	cfg      ConsumerConfig
	receiver txrelay.Receiver
}

// NewConsumer binds a JetStream consumer to a durable receiver.
func NewConsumer(cfg ConsumerConfig, receiver txrelay.Receiver) (*Consumer, error) {
	config, err := cfg.Config.validate()
	if err != nil {
		return nil, err
	}
	cfg.Config = config
	if !validName(cfg.Stream) || !validName(cfg.Durable) {
		return nil, errors.New("txrelay JetStream: invalid stream or durable name")
	}
	if receiver.Store == nil || receiver.Handlers == nil {
		return nil, errors.New("txrelay JetStream: consumer requires an inbox and registry")
	}
	return &Consumer{cfg: cfg, receiver: receiver}, nil
}

// Run binds the durable consumer and retries transient failures until canceled.
func (c *Consumer) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		err := c.run(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, errBrokerURL) || errors.Is(err, errConsumerConfig) || errors.Is(err, jetstream.ErrNotPullConsumer) {
			return err
		}
		c.cfg.Logger.WarnContext(ctx, "txrelay JetStream consumer restarting", "stream", c.cfg.Stream,
			"durable", c.cfg.Durable, "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(retryDelay):
		}
	}
	return nil
}

func (c *Consumer) run(ctx context.Context) error {
	conn, js, err := c.cfg.Config.connect()
	if err != nil {
		return err
	}
	defer conn.Close()
	bindCtx, cancel := context.WithTimeout(ctx, c.cfg.ConnectTimeout)
	consumer, err := js.Consumer(bindCtx, c.cfg.Stream, c.cfg.Durable)
	cancel()
	if err != nil {
		return fmt.Errorf("bind JetStream consumer: %w", err)
	}
	if err := c.validateConsumer(consumer.CachedInfo().Config); err != nil {
		return err
	}

	for ctx.Err() == nil {
		msg, err := consumer.Next(jetstream.FetchContext(ctx))
		if errors.Is(err, nats.ErrTimeout) {
			continue
		}
		if err != nil {
			return fmt.Errorf("receive JetStream delivery: %w", err)
		}
		if ctx.Err() != nil {
			return nil
		}
		if err := c.receive(ctx, msg); err != nil {
			return err
		}
	}
	return nil
}

func (c *Consumer) validateConsumer(cfg jetstream.ConsumerConfig) error {
	if cfg.Durable != c.cfg.Durable || cfg.AckPolicy != jetstream.AckExplicitPolicy ||
		cfg.MaxAckPending != 1 || cfg.MaxDeliver != -1 || cfg.HeadersOnly {
		return errConsumerConfig
	}
	return nil
}

func (c *Consumer) receive(ctx context.Context, msg jetstream.Msg) error {
	metadata, err := msg.Metadata()
	if err != nil {
		return errors.Join(fmt.Errorf("read JetStream delivery metadata: %w", err), msg.NakWithDelay(retryDelay))
	}

	workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.MessageTimeout)
	defer cancel()
	carrier := propagation.MapCarrier{}
	for name, values := range msg.Headers() {
		if len(values) != 0 {
			carrier.Set(strings.ToLower(name), values[0])
		}
	}
	workCtx = propagation.TraceContext{}.Extract(workCtx, carrier)
	workCtx = otel.GetTextMapPropagator().Extract(workCtx, carrier)
	workCtx, span := otel.Tracer(tracerName).Start(workCtx, "txrelay.inbox.receive")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", msg.Subject()), attribute.String("messaging.nats.stream", metadata.Stream))
	traceContext := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(workCtx, traceContext)

	var key []byte
	rawKey := msg.Headers().Get(orderingKey)
	if len(rawKey) <= base64.RawStdEncoding.EncodedLen(512) {
		if decoded, err := base64.RawStdEncoding.DecodeString(rawKey); err == nil {
			key = decoded
		}
	}
	event, err := binding.ToEvent(workCtx, cejetstream.NewMessage(msg))
	if err != nil {
		event = nil
	}
	position := txrelay.Position{
		Protocol: "nats_jetstream", Destination: metadata.Stream, Sequence: &metadata.Sequence.Stream,
		Key: key, Trace: traceContext,
	}
	if err := c.receiver.Receive(workCtx, position, event); err != nil {
		return errors.Join(err, msg.NakWithDelay(retryDelay))
	}
	ackCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), settlementTimeout)
	defer stop()
	if err := msg.DoubleAck(ackCtx); err != nil {
		return fmt.Errorf("confirm JetStream delivery: %w", err)
	}
	return nil
}
