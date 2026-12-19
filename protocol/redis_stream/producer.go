// Package redis_stream publishes and receives CloudEvents through Redis Streams.
package redis_stream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/binding/format"
	"github.com/cloudevents/sdk-go/v2/binding/utils"
	"github.com/redis/go-redis/v9"
	redisstreams "github.com/soyacen/cloudevents_redis_streams"
	"github.com/soyacen/txrelay"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
)

const (
	keyField      = "txrelay-ordering-key"
	tracerName    = "github.com/soyacen/txrelay/protocol/redis_stream"
	maxKeyBytes   = 512
	maxStreamSize = 1024
)

// Producer publishes CloudEvents to a Redis stream, creating it on first send.
type Producer struct {
	sender *redisstreams.Sender
}

// NewProducer binds a publisher to stream. The application owns the client.
func NewProducer(client redis.UniversalClient, stream string) (*Producer, error) {
	if err := validateStream(client, stream); err != nil {
		return nil, err
	}
	sender, err := redisstreams.NewSenderFromClient(client, stream)
	if err != nil {
		return nil, err
	}
	return &Producer{sender: sender}, nil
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
	payload, err := txrelay.MarshalEvent(event)
	if err != nil {
		return err
	}
	if len(key) > maxKeyBytes {
		return errors.New("txrelay Redis Streams: ordering key exceeds 512 bytes")
	}
	ctx, span := otel.Tracer(tracerName).Start(ctx, "txrelay.outbox.publish")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", p.sender.Stream))
	fields := make(map[string]any)
	trace := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, trace)
	if len(key) != 0 {
		fields[keyField] = key
	}
	for name, value := range trace {
		fields[name] = value
	}
	if err := p.sender.SendWithFields(binding.WithForceStructured(ctx), utils.NewStructuredMessage(format.JSON, bytes.NewReader(payload)), fields); err != nil {
		return fmt.Errorf("publish Redis Streams message: %w", err)
	}
	return nil
}
