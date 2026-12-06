package redis_stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/redis/go-redis/v9"
	"github.com/soyacen/txrelay"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
)

const (
	firstID    = "0-0"
	readBlock  = time.Second
	retryDelay = time.Second
)

// ConsumerConfig selects a precreated stream and group. Consumer must be unique
// among the running replicas in the group. ClaimIdle defaults to 30 seconds and
// must exceed MessageTimeout, which defaults to 10 seconds.
type ConsumerConfig struct {
	Stream         string
	Group          string
	Consumer       string
	ClaimIdle      time.Duration
	MessageTimeout time.Duration
	Logger         *slog.Logger
}

// Consumer persists Redis deliveries to an Inbox before acknowledging them.
type Consumer struct {
	client   redis.UniversalClient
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
	return &Consumer{client: client, cfg: cfg, receiver: receiver}, nil
}

// Run consumes new and abandoned deliveries until canceled. A missing group or
// a stream key of the wrong type is a deployment error.
func (c *Consumer) Run(ctx context.Context) error {
	cursor := firstID
	for ctx.Err() == nil {
		next, err := c.poll(ctx, cursor)
		cursor = next
		if err == nil || ctx.Err() != nil {
			continue
		}
		if redis.HasErrorPrefix(err, "NOGROUP") || redis.HasErrorPrefix(err, "WRONGTYPE") {
			return fmt.Errorf("txrelay Redis Streams: precreate stream %q and group %q: %w", c.cfg.Stream, c.cfg.Group, err)
		}
		c.cfg.Logger.WarnContext(ctx, "txrelay Redis Streams consumer retrying", "stream", c.cfg.Stream, "group", c.cfg.Group, "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(retryDelay):
		}
	}
	return nil
}

func (c *Consumer) poll(ctx context.Context, cursor string) (string, error) {
	claimed, next, deleted, err := c.client.XAutoClaimWithDeleted(ctx, &redis.XAutoClaimArgs{
		Stream: c.cfg.Stream, Group: c.cfg.Group, Consumer: c.cfg.Consumer,
		Start: cursor, MinIdle: c.cfg.ClaimIdle, Count: 1,
	}).Result()
	if err != nil {
		return cursor, fmt.Errorf("claim Redis Streams pending delivery: %w", err)
	}
	if len(deleted) != 0 {
		c.cfg.Logger.WarnContext(ctx, "txrelay Redis Streams pending records no longer exist", "stream", c.cfg.Stream,
			"group", c.cfg.Group, "ids", deleted)
	}
	for _, message := range claimed {
		if err := c.receive(ctx, message); err != nil {
			return next, err
		}
	}
	block := readBlock
	if len(claimed) != 0 {
		block = -1
	}
	streams, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: c.cfg.Group, Consumer: c.cfg.Consumer, Streams: []string{c.cfg.Stream, ">"}, Count: 1, Block: block,
	}).Result()
	if errors.Is(err, redis.Nil) {
		return next, nil
	}
	if err != nil {
		return next, fmt.Errorf("read Redis Streams delivery: %w", err)
	}
	for _, stream := range streams {
		for _, message := range stream.Messages {
			if err := c.receive(ctx, message); err != nil {
				return next, err
			}
		}
	}
	return next, nil
}

func (c *Consumer) receive(ctx context.Context, message redis.XMessage) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.MessageTimeout)
	defer cancel()
	propagator := propagation.TraceContext{}
	carrier := propagation.MapCarrier{}
	for _, field := range propagator.Fields() {
		if value, ok := message.Values[field].(string); ok {
			carrier.Set(field, value)
		}
	}
	ctx, span := otel.Tracer(tracerName).Start(propagator.Extract(ctx, carrier), "txrelay.inbox.receive")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", c.cfg.Stream))
	trace := propagation.MapCarrier{}
	propagator.Inject(ctx, trace)
	position := txrelay.Position{Protocol: "redis_stream", Destination: c.cfg.Stream, Trace: trace}
	key, _ := message.Values[keyField].(string)
	payload, _ := message.Values[eventField].(string)
	var event *cloudevents.Event
	if len(key) <= maxKeyBytes {
		position.Key = []byte(key)
		decoded := new(cloudevents.Event)
		if err := json.Unmarshal([]byte(payload), decoded); err == nil {
			event = decoded
		}
	}
	if err := c.receiver.Receive(ctx, position, event); err != nil {
		return fmt.Errorf("persist Redis Streams delivery %s: %w", message.ID, err)
	}
	if err := c.client.XAck(ctx, c.cfg.Stream, c.cfg.Group, message.ID).Err(); err != nil {
		return fmt.Errorf("acknowledge Redis Streams delivery %s: %w", message.ID, err)
	}
	return nil
}
