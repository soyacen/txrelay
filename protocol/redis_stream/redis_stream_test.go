package redis_stream

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/redis/go-redis/v9"
	redisstreams "github.com/soyacen/cloudevents_redis_streams"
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

func testRedisClient(t *testing.T) *redis.Client {
	t.Helper()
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
	return client
}

func TestRecoveryAndCancellation(t *testing.T) {
	client := testRedisClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	stream := "txrelay-test-" + rand.Text()
	group := "orders"
	t.Cleanup(func() { _ = client.Del(context.WithoutCancel(t.Context()), stream).Err() })
	producer, err := NewProducer(client, stream)
	if err != nil {
		t.Fatal(err)
	}
	event := cloudevents.NewEvent()
	event.SetSource("/orders")
	event.SetID("first")
	event.SetType("order.changed")
	key := []byte{0xff, 0, 0x01}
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
	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	const tracestate = "vendor=value"
	traceCtx := propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": traceparent, "tracestate": tracestate})
	if err := producer.Send(traceCtx, key, &event); err != nil {
		t.Fatal(err)
	}
	if count, err := client.XLen(ctx, stream).Result(); err != nil || count != 1 {
		t.Fatalf("producer did not create the stream: length=%d, err=%v", count, err)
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
			receipt.Position.Trace["traceparent"] != traceparent || receipt.Position.Trace["tracestate"] != tracestate {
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

func TestConsumerCreatesStreamAndGroup(t *testing.T) {
	client := testRedisClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	stream, group := "txrelay-test-"+rand.Text(), "orders"
	t.Cleanup(func() { _ = client.Del(context.WithoutCancel(t.Context()), stream).Err() })
	registry, err := txrelay.NewRegistry(handler{})
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := NewConsumer(client, ConsumerConfig{Stream: stream, Group: group, Consumer: "first", GroupStartID: "$"}, txrelay.Receiver{
		Handlers: registry, Store: receiptStore(func(context.Context, txrelay.Receipt) error { return nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(runCtx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for {
		groups, err := client.XInfoGroups(ctx, stream).Result()
		if err == nil && len(groups) == 1 && groups[0].Name == group {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("consumer did not create stream and group: %v, %v", groups, err)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestCloudEventsBindingInteroperability(t *testing.T) {
	client := testRedisClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	stream, group := "txrelay-test-"+rand.Text(), "orders"
	t.Cleanup(func() { _ = client.Del(context.WithoutCancel(t.Context()), stream).Err() })

	producer, err := NewProducer(client, stream)
	if err != nil {
		t.Fatal(err)
	}
	event := cloudevents.NewEvent()
	event.SetSource("/orders")
	event.SetType("order.changed")
	event.SetID("txrelay")
	event.SetExtension("customer", "example")
	payload := []byte{0xff, 0x00, 0x01}
	if err := event.SetData("application/octet-stream", payload); err != nil {
		t.Fatal(err)
	}
	key := []byte{0x00, 0xff}
	if err := producer.Send(ctx, key, &event); err != nil {
		t.Fatal(err)
	}
	nativeConsumer, err := redisstreams.NewConsumerFromClient(client, stream, "native", "native", redisstreams.WithReadBlock(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nativeConsumer.Close(ctx)
	msg, err := nativeConsumer.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if msg.ReadEncoding() != binding.EncodingStructured {
		t.Fatalf("unexpected publisher encoding: %v", msg.ReadEncoding())
	}
	decoded, err := binding.ToEvent(ctx, msg)
	if err != nil || decoded.ID() != event.ID() || !bytes.Equal(decoded.Data(), payload) || decoded.Extensions()["customer"] != "example" {
		t.Fatalf("native consumer decoded %+v: %v", decoded, err)
	}
	if err := msg.Finish(nil); err != nil {
		t.Fatal(err)
	}

	nativeSender, err := redisstreams.NewSenderFromClient(client, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer nativeSender.Close(ctx)
	for _, mode := range []struct {
		id    string
		force func(context.Context) context.Context
	}{{"structured", binding.WithForceStructured}, {"binary", binding.WithForceBinary}} {
		event.SetID(mode.id)
		if err := nativeSender.Send(mode.force(ctx), binding.ToMessage(&event)); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{
		"content-type": "application/cloudevents+json", "data": "invalid JSON",
	}}).Err(); err != nil {
		t.Fatal(err)
	}
	if err := nativeSender.SendWithFields(binding.WithForceBinary(ctx), binding.ToMessage(&event), map[string]any{keyField: strings.Repeat("x", maxKeyBytes+1)}); err != nil {
		t.Fatal(err)
	}

	registry, err := txrelay.NewRegistry(handler{})
	if err != nil {
		t.Fatal(err)
	}
	receipts := make(chan txrelay.Receipt, 5)
	consumer, err := NewConsumer(client, ConsumerConfig{Stream: stream, Group: group, Consumer: "relay"}, txrelay.Receiver{
		Handlers: registry,
		Store: receiptStore(func(ctx context.Context, receipt txrelay.Receipt) error {
			select {
			case receipts <- receipt:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(runCtx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for _, want := range []string{"txrelay", "structured", "binary", "", ""} {
		select {
		case receipt := <-receipts:
			if want == "" {
				if receipt.Disposition != txrelay.Invalid || receipt.Event != nil {
					t.Fatalf("expected invalid receipt: %+v", receipt)
				}
				continue
			}
			if receipt.Disposition != txrelay.Accepted || receipt.Event == nil || receipt.Event.ID() != want ||
				!bytes.Equal(receipt.Event.Data(), payload) || receipt.Event.Extensions()["customer"] != "example" {
				t.Fatalf("unexpected receipt for %q: %+v", want, receipt)
			}
			if want == "txrelay" && !bytes.Equal(receipt.Position.Key, key) {
				t.Fatalf("unexpected ordering key: %x", receipt.Position.Key)
			}
		case <-ctx.Done():
			t.Fatalf("did not receive %q", want)
		}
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
			t.Fatal("receipts were not acknowledged")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestPendingClaimCursor(t *testing.T) {
	client := testRedisClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	stream, group := "txrelay-test-"+rand.Text(), "orders"
	if err := client.XGroupCreateMkStream(ctx, stream, group, "0-0").Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Del(context.WithoutCancel(t.Context()), stream).Err() })
	producer, err := NewProducer(client, stream)
	if err != nil {
		t.Fatal(err)
	}
	event := cloudevents.NewEvent()
	event.SetSource("/orders")
	event.SetType("order.changed")
	const count = 12
	for i := range count {
		event.SetID(fmt.Sprintf("pending-%d", i))
		if err := producer.Send(ctx, nil, &event); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: group, Consumer: "abandoned", Streams: []string{stream, ">"}, Count: count, Block: -1,
	}).Result()
	if err != nil || len(entries) != 1 || len(entries[0].Messages) != count {
		t.Fatalf("leave deliveries pending: %v, %v", entries, err)
	}
	last := entries[0].Messages[count-1].ID
	// Only the final entry is eligible, beyond the first XAUTOCLAIM scan of ten entries.
	if err := client.Do(ctx, "XCLAIM", stream, group, "abandoned", 0, last, "IDLE", 120000, "JUSTID").Err(); err != nil {
		t.Fatal(err)
	}
	registry, err := txrelay.NewRegistry(handler{})
	if err != nil {
		t.Fatal(err)
	}
	received := make(chan txrelay.Receipt, 1)
	consumer, err := NewConsumer(client, ConsumerConfig{Stream: stream, Group: group, Consumer: "live", ClaimIdle: time.Minute}, txrelay.Receiver{
		Handlers: registry,
		Store: receiptStore(func(ctx context.Context, receipt txrelay.Receipt) error {
			select {
			case received <- receipt:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(runCtx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	select {
	case receipt := <-received:
		if receipt.Disposition != txrelay.Accepted || receipt.Event == nil || receipt.Event.ID() != event.ID() {
			t.Fatalf("unexpected reclaimed event: %+v", receipt)
		}
	case <-ctx.Done():
		t.Fatal("did not reclaim the final pending event")
	}
	for {
		pending, err := client.XPending(ctx, stream, group).Result()
		if err != nil {
			t.Fatal(err)
		}
		if pending.Count == count-1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("unexpected remaining pending entries: %+v", pending)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestStructuredReceipt(t *testing.T) {
	registry, _ := txrelay.NewRegistry(handler{})
	for _, tc := range []struct {
		body string
		want txrelay.Disposition
	}{
		{`"datacontenttype":"Application/JSON","data":{"id":1}`, txrelay.Accepted},
		{`"id":"other"`, txrelay.Invalid},
		{`"data":0,"data_base64":"YQ=="`, txrelay.Invalid},
	} {
		msg := redisstreams.NewMessage(redis.XMessage{Values: map[string]any{"content-type": "application/cloudevents+json", "data": `{"specversion":"1.0","type":"order.changed","source":"/orders","id":"one",` + tc.body + `}`}}, nil, "orders", "g")
		var got txrelay.Receipt
		c := Consumer{cfg: ConsumerConfig{Stream: "orders", MessageTimeout: time.Second}, receiver: txrelay.Receiver{Handlers: registry, Store: receiptStore(func(_ context.Context, r txrelay.Receipt) error { got = r; return nil })}}
		if err := c.receive(t.Context(), msg); err != nil || got.Disposition != tc.want {
			t.Errorf("%s: disposition=%v err=%v", tc.body, got.Disposition, err)
		}
	}
}

type interruptedClient struct {
	redis.UniversalClient
	calls  int
	cancel context.CancelFunc
}

func (c *interruptedClient) XGroupCreateMkStream(ctx context.Context, stream, group, start string) *redis.StatusCmd {
	c.calls++
	if c.calls == 2 {
		c.cancel()
	}
	return redis.NewStatusResult("", io.EOF)
}

func TestConsumerRetriesTransientEOF(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		client := &interruptedClient{cancel: cancel}
		registry, _ := txrelay.NewRegistry(handler{})
		consumer, err := NewConsumer(client, ConsumerConfig{Stream: "orders", Group: "test", Consumer: "c"}, txrelay.Receiver{
			Handlers: registry, Store: receiptStore(func(context.Context, txrelay.Receipt) error { return nil }),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := consumer.Run(ctx); err != nil || client.calls != 2 {
			t.Fatalf("calls=%d, err=%v", client.calls, err)
		}
	})
}

func TestAmbiguousBinaryAttributes(t *testing.T) {
	registry, _ := txrelay.NewRegistry(handler{})
	for name, value := range map[string]string{"CE_ID": "two", "ce_datacontenttype": "text/plain"} {
		fields := map[string]any{"ce_specversion": "1.0", "ce_id": "one", "ce_type": "order.changed", "ce_source": "/orders", "content-type": "application/json", "data": "{}"}
		fields[name] = value
		msg := redisstreams.NewMessage(redis.XMessage{Values: fields}, nil, "orders", "g")
		var got txrelay.Receipt
		c := Consumer{cfg: ConsumerConfig{Stream: "orders", MessageTimeout: time.Second}, receiver: txrelay.Receiver{Handlers: registry, Store: receiptStore(func(_ context.Context, r txrelay.Receipt) error { got = r; return nil })}}
		if err := c.receive(t.Context(), msg); err != nil || got.Disposition != txrelay.Invalid {
			t.Errorf("%s: disposition=%v err=%v", name, got.Disposition, err)
		}
	}
}
