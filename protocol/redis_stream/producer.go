// Package redis_stream publishes and receives CloudEvents through Redis Streams.
package redis_stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/redis/go-redis/v9"
	"github.com/soyacen/txrelay"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
)

const (
	eventField    = "event"
	keyField      = "txrelay-ordering-key"
	tracerName    = "github.com/soyacen/txrelay/protocol/redis_stream"
	maxKeyBytes   = 512
	maxStreamSize = 1024
)

// Producer publishes CloudEvents to a precreated Redis stream.
type Producer struct {
	client redis.UniversalClient
	stream string
}

// NewProducer binds a publisher to stream. The application owns the client.
func NewProducer(client redis.UniversalClient, stream string) (*Producer, error) {
	if err := validateStream(client, stream); err != nil {
		return nil, err
	}
	return &Producer{client: client, stream: stream}, nil
}

func validateStream(client redis.UniversalClient, stream string) error {
	if client == nil {
		return errors.New("txrelay Redis Streams: a Redis client is required")
	}
	if strings.TrimSpace(stream) == "" || len(stream) > maxStreamSize {
		return errors.New("txrelay Redis Streams: invalid stream name")
	}
	return nil
}

// Outbox binds the producer to a txrelay Outbox worker.
func (p *Producer) Outbox() txrelay.HandleFunc {
	return func(ctx context.Context, delivery txrelay.Delivery) error {
		return p.Send(ctx, delivery.Position.Key, delivery.Event)
	}
}

// Send waits for Redis to return the ID of the appended event.
func (p *Producer) Send(ctx context.Context, key []byte, event *cloudevents.Event) error {
	if err := txrelay.ValidateEvent(event); err != nil {
		return err
	}
	if len(key) > maxKeyBytes {
		return errors.New("txrelay Redis Streams: ordering key exceeds 512 bytes")
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode Redis Streams CloudEvent: %w", err)
	}
	ctx, span := otel.Tracer(tracerName).Start(ctx, "txrelay.outbox.publish")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", p.stream))
	trace := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, trace)
	values := map[string]any{eventField: payload}
	if len(key) != 0 {
		values[keyField] = key
	}
	for name, value := range trace {
		values[name] = value
	}
	id, err := p.client.XAdd(ctx, &redis.XAddArgs{Stream: p.stream, NoMkStream: true, Values: values}).Result()
	if errors.Is(err, redis.Nil) || (err == nil && id == "") {
		return fmt.Errorf("publish Redis Streams message: stream %q must be precreated", p.stream)
	}
	if err != nil {
		return fmt.Errorf("publish Redis Streams message: %w", err)
	}
	return nil
}
