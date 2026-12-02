package nats_jetstream

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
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

func TestConnectionErrorsRedactInvalidBrokerCredentials(t *testing.T) {
	const credential = "unprintable-secret"
	config := Config{URL: "nats://user:" + credential + "@[%invalid]"}
	_, _, err := config.connect()
	if !errors.Is(err, errBrokerURL) || strings.Contains(err.Error(), credential) {
		t.Fatalf("unexpected URL handling: %v", err)
	}
}

type testMessage struct {
	jetstream.Msg
	msg *nats.Msg
	ack func(context.Context) error
	nak func(time.Duration) error
}

func (m testMessage) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{Stream: "ORDERS", Sequence: jetstream.SequencePair{Stream: ^uint64(0), Consumer: 10}}, nil
}

func (m testMessage) Data() []byte                           { return m.msg.Data }
func (m testMessage) Headers() nats.Header                   { return m.msg.Header }
func (m testMessage) Subject() string                        { return m.msg.Subject }
func (m testMessage) DoubleAck(ctx context.Context) error    { return m.ack(ctx) }
func (m testMessage) NakWithDelay(delay time.Duration) error { return m.nak(delay) }

func TestConsumerRequiresSinglePendingExplicitAck(t *testing.T) {
	consumer := Consumer{cfg: ConsumerConfig{Durable: "worker"}}
	valid := jetstream.ConsumerConfig{
		Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: 1, MaxDeliver: -1,
	}
	if err := consumer.validateConsumer(valid); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*jetstream.ConsumerConfig){
		func(cfg *jetstream.ConsumerConfig) { cfg.Durable = "" },
		func(cfg *jetstream.ConsumerConfig) { cfg.AckPolicy = jetstream.AckAllPolicy },
		func(cfg *jetstream.ConsumerConfig) { cfg.MaxAckPending = 2 },
		func(cfg *jetstream.ConsumerConfig) { cfg.MaxDeliver = 3 },
		func(cfg *jetstream.ConsumerConfig) { cfg.HeadersOnly = true },
	} {
		cfg := valid
		change(&cfg)
		if err := consumer.validateConsumer(cfg); !errors.Is(err, errConsumerConfig) {
			t.Fatalf("accepted config: %+v", cfg)
		}
	}
}

func TestReceiveUsesStreamSequenceAndSettlesAfterCommit(t *testing.T) {
	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	key := []byte{0, 0xff, 'a'}
	event := cloudevents.NewEvent()
	event.SetSource("/orders")
	event.SetID("first")
	event.SetType("order.created")
	ctx := propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{"traceparent": traceparent})
	structured, err := encode(ctx, "orders.created", key, &event)
	if err != nil {
		t.Fatal(err)
	}
	binary := &nats.Msg{Subject: structured.Subject, Data: []byte(`{"id":"first"}`), Header: nats.Header{
		"ce-specversion": {"1.0"}, "ce-type": {"order.created"}, "ce-id": {"first"}, "ce-source": {"/orders"},
		"ce-datacontenttype": {"application/json"}, "traceparent": {traceparent}, orderingKey: {structured.Header.Get(orderingKey)},
	}}
	malformed := &nats.Msg{Subject: structured.Subject, Data: []byte("bad JSON"), Header: structured.Header}
	registry, err := txrelay.NewRegistry(orderHandler{})
	if err != nil {
		t.Fatal(err)
	}
	dbErr, ackErr := errors.New("database unavailable"), errors.New("ack lost")
	for _, test := range []struct {
		name          string
		msg           *nats.Msg
		disposition   txrelay.Disposition
		dbErr, ackErr error
	}{
		{name: "structured", msg: structured},
		{name: "binary", msg: binary},
		{name: "invalid", msg: malformed, disposition: txrelay.Invalid},
		{name: "nak", msg: structured, dbErr: dbErr},
		{name: "lost ack", msg: structured, ackErr: ackErr},
	} {
		t.Run(test.name, func(t *testing.T) {
			runCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			writes, acks, naks := 0, 0, 0
			consumer, err := NewConsumer(ConsumerConfig{Config: Config{URL: nats.DefaultURL}, Stream: "ORDERS", Durable: "worker"}, txrelay.Receiver{
				Handlers: registry,
				Store: receiptStore(func(work context.Context, receipt txrelay.Receipt) error {
					cancel()
					if work.Err() != nil {
						t.Fatal("shutdown canceled in-flight work")
					}
					position := receipt.Position
					if position.Protocol != "nats_jetstream" || position.Destination != "ORDERS" ||
						position.Sequence == nil || *position.Sequence != ^uint64(0) || !bytes.Equal(position.Key, key) ||
						position.Trace["traceparent"] != traceparent {
						t.Fatalf("unexpected position: %#v", position)
					}
					if receipt.Disposition != test.disposition || (receipt.Event != nil && receipt.Event.ID() != event.ID()) {
						t.Fatalf("unexpected receipt: %#v", receipt)
					}
					writes++
					return test.dbErr
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			err = consumer.receive(runCtx, testMessage{
				msg: test.msg,
				ack: func(ctx context.Context) error {
					if ctx.Err() != nil || writes != 1 || test.dbErr != nil {
						t.Fatal("ack before commit or after cancellation")
					}
					acks++
					return test.ackErr
				},
				nak: func(delay time.Duration) error {
					if delay <= 0 || writes != 1 || test.dbErr == nil {
						t.Fatal("nak without delayed retry of the failed write")
					}
					naks++
					return nil
				},
			})
			want := test.dbErr
			if want == nil {
				want = test.ackErr
			}
			if !errors.Is(err, want) || acks+naks != 1 {
				t.Fatalf("settlement: ack=%d nak=%d error=%v, want %v", acks, naks, err, want)
			}
		})
	}
}
