package redis_stream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/redis/go-redis/v9"
	redisstreams "github.com/soyacen/cloudevents_redis_streams"
	"github.com/soyacen/txrelay"
	"github.com/soyacen/txrelay/internal/cewire"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
)

const retryDelay = time.Second

// ConsumerConfig selects a stream and group, created automatically if absent. Consumer must be unique
// among the running replicas in the group. ClaimIdle defaults to 30 seconds and
// must exceed MessageTimeout, which defaults to 10 seconds. GroupStartID defaults to "0-0".
type ConsumerConfig struct {
	Stream         string
	Group          string
	Consumer       string
	GroupStartID   string
	ClaimIdle      time.Duration
	MessageTimeout time.Duration
	Logger         *slog.Logger
}

// Consumer persists Redis deliveries to an Inbox before acknowledging them.
type Consumer struct {
	consumer *redisstreams.Consumer
	cfg      ConsumerConfig
	receiver txrelay.Receiver
}

// NewConsumer binds a Redis consumer to a durable receiver. The application owns the client.
func NewConsumer(client redis.UniversalClient, cfg ConsumerConfig, receiver txrelay.Receiver) (*Consumer, error) {
	if err := validateStream(client, cfg.Stream); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.Group) == "" || strings.TrimSpace(cfg.Consumer) == "" {
		return nil, errors.New("txrelay Redis Streams: group and consumer names are required")
	}
	if receiver.Store == nil || receiver.Handlers == nil {
		return nil, errors.New("txrelay Redis Streams: consumer requires an inbox and registry")
	}
	if cfg.ClaimIdle == 0 {
		cfg.ClaimIdle = 30 * time.Second
	}
	if cfg.MessageTimeout == 0 {
		cfg.MessageTimeout = 10 * time.Second
	}
	if cfg.MessageTimeout <= 0 || cfg.ClaimIdle < time.Millisecond || cfg.ClaimIdle.Truncate(time.Millisecond) <= cfg.MessageTimeout {
		return nil, errors.New("txrelay Redis Streams: claim idle time must exceed the positive message timeout")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.GroupStartID == "" {
		cfg.GroupStartID = "0-0"
	}
	consumer, err := redisstreams.NewConsumerFromClient(client, cfg.Stream, cfg.Group, cfg.Consumer,
		redisstreams.WithGroupStartID(cfg.GroupStartID),
		redisstreams.WithReadBlock(time.Second),
		redisstreams.WithAutoClaimMinIdle(cfg.ClaimIdle),
		redisstreams.WithDeletedPendingHandler(func(ids []string) {
			cfg.Logger.Warn("txrelay Redis Streams pending records no longer exist", "stream", cfg.Stream, "group", cfg.Group, "ids", ids)
		}),
	)
	if err != nil {
		return nil, err
	}
	return &Consumer{consumer: consumer, cfg: cfg, receiver: receiver}, nil
}

// Run consumes new and abandoned deliveries until canceled. A stream key with
// an incompatible Redis type is a deployment error.
func (c *Consumer) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		message, err := c.consumer.ReceiveMessage(ctx)
		// Redis can return EOF after a dropped connection while the consumer is still active.
		if ctx.Err() != nil {
			return nil
		}
		if redis.HasErrorPrefix(err, "WRONGTYPE") {
			return fmt.Errorf("txrelay Redis Streams: stream %q has an incompatible type: %w", c.cfg.Stream, err)
		}
		if err == nil {
			err = c.receive(ctx, message)
		}
		if err == nil || ctx.Err() != nil {
			continue
		}
		c.cfg.Logger.WarnContext(ctx, "txrelay Redis Streams consumer retrying", "stream", c.cfg.Stream, "group", c.cfg.Group, "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(retryDelay):
		}
	}
	return nil
}

func (c *Consumer) receive(ctx context.Context, message *redisstreams.Message) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.MessageTimeout)
	defer cancel()
	propagator := propagation.TraceContext{}
	carrier := propagation.MapCarrier{}
	for _, field := range propagator.Fields() {
		if value, ok := message.Msg.Values[field].(string); ok {
			carrier.Set(field, value)
		}
	}
	ctx, span := otel.Tracer(tracerName).Start(propagator.Extract(ctx, carrier), "txrelay.inbox.receive")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", c.cfg.Stream))
	trace := propagation.MapCarrier{}
	propagator.Inject(ctx, trace)
	position := txrelay.Position{Protocol: "redis_stream", Destination: c.cfg.Stream, Trace: trace}
	raw, present := message.Msg.Values[keyField]
	key, ok := raw.(string)
	var event *cloudevents.Event
	if !present || (ok && len(key) > 0 && len(key) <= maxKeyBytes) {
		if present {
			position.Key = []byte(key)
		}
		event = cewire.Decode(ctx, message)
	}
	if err := c.receiver.Receive(ctx, position, event); err != nil {
		return fmt.Errorf("persist Redis Streams delivery %s: %w", message.Msg.ID, err)
	}
	if err := message.FinishWithContext(ctx, nil); err != nil {
		return fmt.Errorf("acknowledge Redis Streams delivery %s: %w", message.Msg.ID, err)
	}
	return nil
}
