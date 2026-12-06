package redis_stream

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/redis/go-redis/v9"
	"github.com/soyacen/txrelay"
	"go.opentelemetry.io/otel/propagation"
)

type receiptStore func(context.Context, txrelay.Receipt) error

func (store receiptStore) Receive(ctx context.Context, receipt txrelay.Receipt) error {
	return store(ctx, receipt)
}

type handler struct{}

func (handler) EventTypes() []string { return []string{"order.changed"} }

func (handler) Handle(context.Context, *cloudevents.Event) error { return nil }

func TestRecoveryAndCancellation(t *testing.T) {
	endpoint := os.Getenv("TXRELAY_TEST_REDIS_URL")
	if endpoint == "" {
		t.Skip("set TXRELAY_TEST_REDIS_URL for disposable Redis integration tests")
	}
	options, err := redis.ParseURL(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	options.ContextTimeoutEnabled = true
	client := redis.NewClient(options)
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	stream := "txrelay-test-" + rand.Text()
	group := "orders"
	producer, err := NewProducer(client, stream)
	if err != nil {
		t.Fatal(err)
	}
	event := cloudevents.NewEvent()
	event.SetSource("/orders")
	event.SetID("first")
	event.SetType("order.changed")
	key := []byte{0xff, 0, 0x01}
	if err := producer.Send(ctx, key, &event); err == nil || !strings.Contains(err.Error(), "precreated") {
		t.Fatalf("publish to unprovisioned stream: %v", err)
	}
	registry, err := txrelay.NewRegistry(handler{})
	if err != nil {
		t.Fatal(err)
	}
	firstPending := make(chan struct{}, 1)
	first, err := NewConsumer(client, ConsumerConfig{Stream: stream, Group: group, Consumer: "first"}, txrelay.Receiver{
		Handlers: registry,
		Store: receiptStore(func(context.Context, txrelay.Receipt) error {
			select {
			case firstPending <- struct{}{}:
			default:
			}
			return errors.New("inbox unavailable before commit")
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Run(ctx); err == nil || !redis.HasErrorPrefix(err, "NOGROUP") {
		t.Fatalf("consume without preprovisioned group: %v", err)
	}
	if err := client.XGroupCreateMkStream(ctx, stream, group, "0-0").Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Del(context.WithoutCancel(t.Context()), stream).Err() })
	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	traceCtx := propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": traceparent})
	if err := producer.Send(traceCtx, key, &event); err != nil {
		t.Fatal(err)
	}
	firstCtx, stopFirst := context.WithCancel(ctx)
	defer stopFirst()
	firstDone := make(chan error, 1)
	go func() { firstDone <- first.Run(firstCtx) }()
	select {
	case <-firstPending:
	case <-ctx.Done():
		t.Fatal("first consumer did not receive event")
	}
	stopFirst()
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	pending, err := client.XPending(ctx, stream, group).Result()
	if err != nil || pending.Count != 1 || pending.Consumers["first"] != 1 {
		t.Fatalf("failed receipt was not pending on first consumer: %+v, %v", pending, err)
	}
	received := make(chan txrelay.Receipt, 1)
	second, err := NewConsumer(client, ConsumerConfig{
		Stream: stream, Group: group, Consumer: "second", ClaimIdle: time.Second, MessageTimeout: 500 * time.Millisecond,
	}, txrelay.Receiver{Handlers: registry, Store: receiptStore(func(_ context.Context, receipt txrelay.Receipt) error {
		received <- receipt
		return nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	secondCtx, stopSecond := context.WithCancel(ctx)
	defer stopSecond()
	secondDone := make(chan error, 1)
	go func() { secondDone <- second.Run(secondCtx) }()
	select {
	case receipt := <-received:
		if receipt.Event == nil || receipt.Event.ID() != event.ID() || receipt.Disposition != txrelay.Accepted ||
			!bytes.Equal(receipt.Position.Key, key) || receipt.Position.Sequence != nil ||
			receipt.Position.Protocol != "redis_stream" || receipt.Position.Destination != stream ||
			receipt.Position.Trace["traceparent"] != traceparent {
			t.Fatalf("unexpected recovered receipt: %+v", receipt)
		}
	case <-ctx.Done():
		t.Fatal("second consumer did not reclaim the event")
	}
	for {
		pending, err := client.XPending(ctx, stream, group).Result()
		if err != nil {
			t.Fatal(err)
		}
		if pending.Count == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("persisted receipt was not acknowledged")
		case <-time.After(10 * time.Millisecond):
		}
	}
	stopSecond()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("consumer did not stop while the stream was idle")
	}
}
