package amqp

import (
	"bytes"
	"context"
	"errors"
	"testing"

	wire "github.com/Azure/go-amqp"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/soyacen/txrelay"
	"go.opentelemetry.io/otel/propagation"
)

type receiptStore func(context.Context, txrelay.Receipt) error

func (f receiptStore) Receive(ctx context.Context, receipt txrelay.Receipt) error {
	return f(ctx, receipt)
}

type orderHandler struct{}

func (orderHandler) EventTypes() []string                             { return []string{"order.created"} }
func (orderHandler) Handle(context.Context, *cloudevents.Event) error { return nil }

type testSettlements struct {
	accept  func(context.Context) error
	release func(context.Context) error
}

func (s testSettlements) AcceptMessage(ctx context.Context, _ *wire.Message) error {
	return s.accept(ctx)
}

func (s testSettlements) ReleaseMessage(ctx context.Context, _ *wire.Message) error {
	return s.release(ctx)
}

func TestAcceptsOnlyBrokerAccepted(t *testing.T) {
	for _, state := range []wire.DeliveryState{nil, &wire.StateRejected{}, &wire.StateReleased{}, &wire.StateModified{}, &wire.StateReceived{}} {
		if err := accepted(state); err == nil {
			t.Errorf("unexpected success for %T", state)
		}
	}
	if err := accepted(&wire.StateAccepted{}); err != nil {
		t.Fatal(err)
	}
}

func TestReceiveCommitsBeforeSettlement(t *testing.T) {
	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	key := []byte{0, 0xff, 'a'}
	event := cloudevents.NewEvent()
	event.SetSource("/orders")
	event.SetID("first")
	event.SetType("order.created")
	ctx := propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{"traceparent": traceparent})
	structured, err := encode(ctx, key, &event)
	if err != nil || structured.Header == nil || !structured.Header.Durable {
		t.Fatalf("encode durable CloudEvent: %v", err)
	}
	binary := wire.NewMessage([]byte(`{"id":"first"}`))
	binary.Properties = &wire.MessageProperties{ContentType: new("application/json")}
	binary.ApplicationProperties = map[string]any{
		"cloudEvents:specversion": "1.0",
		"cloudEvents:id":          "first",
		"cloudEvents:source":      "/orders",
		"cloudEvents:type":        "order.created",
		"traceparent":             traceparent,
		orderingKey:               key,
	}
	invalid := wire.NewMessage([]byte("unrecognized"))
	invalid.ApplicationProperties = structured.ApplicationProperties
	registry, err := txrelay.NewRegistry(orderHandler{})
	if err != nil {
		t.Fatal(err)
	}
	storeErr, ackErr := errors.New("database unavailable"), errors.New("ack lost")
	for _, test := range []struct {
		name             string
		msg              *wire.Message
		disposition      txrelay.Disposition
		storeErr, ackErr error
	}{
		{name: "structured", msg: structured},
		{name: "binary", msg: binary},
		{name: "invalid", msg: invalid, disposition: txrelay.Invalid},
		{name: "release", msg: structured, storeErr: storeErr},
		{name: "unknown settlement", msg: structured, ackErr: ackErr},
	} {
		t.Run(test.name, func(t *testing.T) {
			runCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			writes, accepts, releases := 0, 0, 0
			consumer, err := NewConsumer(Config{URL: "amqp://localhost", Address: "/queues/orders"}, txrelay.Receiver{
				Handlers: registry,
				Store: receiptStore(func(work context.Context, receipt txrelay.Receipt) error {
					cancel()
					if work.Err() != nil {
						t.Fatal("shutdown canceled in-flight write")
					}
					position := receipt.Position
					if position.Protocol != "amqp" || position.Destination != "/queues/orders" ||
						position.Sequence != nil || !bytes.Equal(position.Key, key) || position.Trace["traceparent"] != traceparent {
						t.Fatalf("unexpected position: %#v", position)
					}
					if receipt.Disposition != test.disposition || (receipt.Event != nil && receipt.Event.ID() != event.ID()) {
						t.Fatalf("unexpected receipt: %#v", receipt)
					}
					writes++
					return test.storeErr
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			err = consumer.receive(runCtx, testSettlements{
				accept: func(ctx context.Context) error {
					if ctx.Err() != nil || writes != 1 || test.storeErr != nil {
						t.Fatal("accept before commit or after cancellation")
					}
					accepts++
					return test.ackErr
				},
				release: func(ctx context.Context) error {
					if ctx.Err() != nil || writes != 1 || test.storeErr == nil {
						t.Fatal("release without a failed write")
					}
					releases++
					return nil
				},
			}, test.msg)
			want := test.storeErr
			if want == nil {
				want = test.ackErr
			}
			if !errors.Is(err, want) {
				t.Fatalf("unexpected settlement error: %v", err)
			}
			if accepts+releases != 1 {
				t.Fatalf("expected one settlement, got accepted=%d released=%d", accepts, releases)
			}
		})
	}
}

func TestMalformedOrderingKeyIsNotAnUnorderedEvent(t *testing.T) {
	registry, _ := txrelay.NewRegistry(orderHandler{})
	for _, key := range []any{"text", []byte{}, make([]byte, 513)} {
		msg := wire.NewMessage([]byte(`{"specversion":"1.0","type":"order.created","source":"/orders","id":"id"}`))
		msg.Properties = &wire.MessageProperties{ContentType: new("application/cloudevents+json")}
		msg.ApplicationProperties = map[string]any{orderingKey: key}
		var got txrelay.Receipt
		c, err := NewConsumer(Config{URL: "amqp://localhost", Address: "orders"}, txrelay.Receiver{Handlers: registry, Store: receiptStore(func(_ context.Context, r txrelay.Receipt) error { got = r; return nil })})
		if err != nil {
			t.Fatal(err)
		}
		err = c.receive(t.Context(), testSettlements{accept: func(context.Context) error { return nil }}, msg)
		if err != nil || got.Disposition != txrelay.Invalid || got.Position.Key != nil {
			t.Errorf("invalid key %T: %+v, %v", key, got, err)
		}
	}
}

func TestAMQPValueBody(t *testing.T) {
	registry, _ := txrelay.NewRegistry(orderHandler{})
	var got txrelay.Receipt
	c, err := NewConsumer(Config{URL: "amqp://localhost", Address: "orders"}, txrelay.Receiver{Handlers: registry, Store: receiptStore(func(_ context.Context, r txrelay.Receipt) error { got = r; return nil })})
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []any{"hello", []byte("hello"), int64(1)} {
		msg := &wire.Message{Value: body, ApplicationProperties: map[string]any{"cloudEvents:specversion": "1.0", "cloudEvents:type": "order.created", "cloudEvents:id": "one", "cloudEvents:source": "/orders"}}
		if err := c.receive(t.Context(), testSettlements{accept: func(context.Context) error { return nil }}, msg); err != nil {
			t.Fatal(err)
		}
		if _, unsupported := body.(int64); unsupported {
			if got.Disposition != txrelay.Invalid {
				t.Fatal("unsupported body treated as empty")
			}
		} else if got.Event == nil || string(got.Event.Data()) != "hello" {
			t.Errorf("lost %T body", body)
		}
	}
}
