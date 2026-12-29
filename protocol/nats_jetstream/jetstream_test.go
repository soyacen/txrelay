package nats_jetstream

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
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

func TestDecodeRejectsAmbiguousAndUnsupportedEnvelopes(t *testing.T) {
	for _, tc := range []struct{ name, fields string }{
		{"both encodings", `"specversion":"1.0","data_base64":"YQ==","data":0`},
		{"both encodings reversed", `"specversion":"1.0","data":0,"data_base64":"YQ=="`},
		{"unsupported version", `"datacontentencoding":"","specversion":"0.3"`},
		{"duplicate encoding", `"specversion":"1.0","data_base64":"YQ==","data_base64":"Yg=="`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := []byte(`{"source":"/orders","id":"a","type":"order.created",` + tc.fields + `}`)
			if event := decodeEvent(t.Context(), testMessage{msg: &nats.Msg{Data: data}}); event != nil {
				t.Fatalf("unexpected accepted event: %v", event)
			}
		})
	}
}

func TestStructuredPayloadBeforeVersion(t *testing.T) {
	data := []byte(`{"data_base64":"AP9h","specversion":"1.0","source":"/orders","id":"a","type":"order.created"}`)
	event := decodeEvent(t.Context(), testMessage{msg: &nats.Msg{Data: data}})
	if event == nil || !bytes.Equal(event.Data(), []byte{0, 0xff, 'a'}) {
		t.Fatalf("unexpected structured event: %v", event)
	}
}

func TestConnectionErrorsRedactInvalidBrokerCredentials(t *testing.T) {
	const credential = "unprintable-secret"
	config := Config{URL: "nats://user:" + credential + "@[%invalid]"}
	config, err := config.validate()
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = config.connect(t.Context())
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
	invalidBase64 := &nats.Msg{
		Subject: structured.Subject, Header: structured.Header,
		Data: []byte(`{"specversion":"1.0","source":"/orders","id":"first","type":"order.created","data_base64":0}`),
	}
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
		{name: "nonstring data_base64", msg: invalidBase64, disposition: txrelay.Invalid},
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

func TestReceiveBinaryDataAndInvalidOrderingKeys(t *testing.T) {
	registry, err := txrelay.NewRegistry(orderHandler{})
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte{0, 0xff, 'a'}
	maxKey := bytes.Repeat([]byte{0xff}, 512)
	for _, tc := range []struct {
		name        string
		contentType string
		data        []byte
		keyHeaders  nats.Header
		key         []byte
		invalid     bool
	}{
		{name: "JSON", contentType: "application/json", data: []byte("{}")},
		{name: "mixed case JSON", contentType: "Application/JSON", data: []byte("{}")},
		{name: "octets", contentType: "application/octet-stream", data: raw},
		{name: "text", contentType: "text/plain", data: []byte("hello")},
		{name: "missing type", data: raw},
		{name: "JSON suffix", contentType: "application/vnd.order+json", data: []byte("{}")},
		{name: "malformed JSON", contentType: "application/json", data: []byte("bad JSON"), invalid: true},
		{name: "capitalized content type", keyHeaders: nats.Header{"Content-Type": {"application/json"}}, data: []byte("bad JSON"), invalid: true},
		{name: "conflicting content types", contentType: "text/plain", keyHeaders: nats.Header{"ce-datacontenttype": {"application/json"}}, data: []byte("{}"), invalid: true},
		{name: "malformed JSON with valid key", contentType: "application/json", data: []byte("bad JSON"), keyHeaders: nats.Header{orderingKey: {"YQ"}}, key: []byte("a"), invalid: true},
		{name: "invalid UTF8 JSON", contentType: "application/json", data: []byte{'"', 0xff, '"'}, invalid: true},
		{name: "malformed JSON suffix", contentType: "application/vnd.order+json", data: []byte("bad JSON"), invalid: true},
		{name: "valid key", data: raw, keyHeaders: nats.Header{orderingKey: {base64.RawStdEncoding.EncodeToString(raw)}}, key: raw},
		{name: "maximum key", data: raw, keyHeaders: nats.Header{orderingKey: {base64.RawStdEncoding.EncodeToString(maxKey)}}, key: maxKey},
		{name: "empty key", keyHeaders: nats.Header{orderingKey: {""}}, invalid: true},
		{name: "no header values", keyHeaders: nats.Header{orderingKey: nil}, invalid: true},
		{name: "bad base64", keyHeaders: nats.Header{orderingKey: {"!"}}, invalid: true},
		{name: "noncanonical key", keyHeaders: nats.Header{orderingKey: {"YR"}}, invalid: true},
		{name: "oversized key", keyHeaders: nats.Header{orderingKey: {base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 513))}}, invalid: true},
		{name: "repeated key", keyHeaders: nats.Header{orderingKey: {"YQ", "Yg"}}, invalid: true},
		{name: "different case", data: raw, keyHeaders: nats.Header{strings.ToLower(orderingKey): {"YQ"}}, key: []byte("a")},
		{name: "duplicate case", keyHeaders: nats.Header{orderingKey: {"YQ"}, strings.ToLower(orderingKey): {"Yg"}}, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			headers := nats.Header{
				"ce-specversion": {"1.0"}, "ce-id": {"first"}, "ce-type": {"order.created"}, "ce-source": {"/orders"},
			}
			if tc.contentType != "" {
				headers.Set("content-type", tc.contentType)
			}
			for name, values := range tc.keyHeaders {
				headers[name] = values
			}
			committed, acked := false, false
			consumer, err := NewConsumer(ConsumerConfig{Config: Config{URL: nats.DefaultURL}, Stream: "ORDERS", Durable: "worker"}, txrelay.Receiver{
				Handlers: registry,
				Store: receiptStore(func(_ context.Context, receipt txrelay.Receipt) error {
					if !bytes.Equal(receipt.Position.Key, tc.key) {
						t.Fatalf("ordering key = %x, want %x", receipt.Position.Key, tc.key)
					}
					if tc.invalid {
						if receipt.Disposition != txrelay.Invalid || receipt.Event != nil {
							t.Fatalf("expected diagnostic receipt, got %+v", receipt)
						}
					} else {
						if receipt.Disposition != txrelay.Accepted || receipt.Event == nil {
							t.Fatalf("expected accepted receipt, got %+v", receipt)
						}
						payload, err := json.Marshal(receipt.Event)
						if err != nil {
							t.Fatal(err)
						}
						var restored cloudevents.Event
						if err := json.Unmarshal(payload, &restored); err != nil {
							t.Fatal(err)
						}
						if !bytes.Equal(restored.Data(), tc.data) || restored.DataContentType() != tc.contentType {
							t.Fatalf("payload or media type changed: %x (%q)", restored.Data(), restored.DataContentType())
						}
					}
					committed = true
					return nil
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			err = consumer.receive(t.Context(), testMessage{
				msg: &nats.Msg{Header: headers, Data: tc.data},
				ack: func(context.Context) error {
					if !committed {
						t.Fatal("ack before commit")
					}
					acked = true
					return nil
				},
				nak: func(time.Duration) error {
					t.Fatal("unexpected NAK")
					return nil
				},
			})
			if err != nil || !acked {
				t.Fatalf("delivery not acknowledged: %v", err)
			}
		})
	}
}

func TestStructuredJSONMediaTypes(t *testing.T) {
	for _, media := range []string{"Application/JSON", "application/order+json; charset=utf-8"} {
		for _, payload := range []string{`{"n":12345678901234567890}`, `"123"`} {
			body := []byte(`{"data":` + payload + `,"specversion":"1.0","id":"a","source":"/orders","type":"order.created","datacontenttype":"` + media + `"}`)
			event := decodeEvent(t.Context(), testMessage{msg: &nats.Msg{Data: body}})
			if event == nil || string(event.Data()) != payload || event.DataContentType() != media {
				t.Errorf("lost structured JSON %s (%s): %v", payload, media, event)
			}
		}
	}
}

func TestBinaryRejectsRepeatedIdentity(t *testing.T) {
	headers := nats.Header{"ce-specversion": {"1.0"}, "ce-id": {"one", "two"}, "ce-source": {"/orders"}, "ce-type": {"order.created"}}
	if got := decodeEvent(t.Context(), testMessage{msg: &nats.Msg{Header: headers}}); got != nil {
		t.Fatalf("ambiguous identity accepted: %s", got.ID())
	}
}
