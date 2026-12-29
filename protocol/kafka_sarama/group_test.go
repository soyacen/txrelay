package kafka_sarama

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/cloudevents/sdk-go/protocol/kafka_sarama/v2"
	cloudevents "github.com/cloudevents/sdk-go/v2"

	"github.com/soyacen/txrelay"
)

type stubSession struct {
	ctx context.Context

	mu     sync.Mutex
	marked int
}

func (s *stubSession) Claims() map[string][]int32 { return map[string][]int32{"topic": {0}} }
func (s *stubSession) MemberID() string           { return "member" }
func (s *stubSession) GenerationID() int32        { return 1 }
func (s *stubSession) MarkOffset(string, int32, int64, string) {
}
func (s *stubSession) Commit() {}
func (s *stubSession) ResetOffset(string, int32, int64, string) {
}
func (s *stubSession) MarkMessage(*sarama.ConsumerMessage, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.marked++
}
func (s *stubSession) Context() context.Context { return s.ctx }

func (s *stubSession) markedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.marked
}

type stubClaim struct {
	messages <-chan *sarama.ConsumerMessage
}

func (c *stubClaim) Topic() string                            { return "topic" }
func (c *stubClaim) Partition() int32                         { return 0 }
func (c *stubClaim) InitialOffset() int64                     { return 0 }
func (c *stubClaim) HighWaterMarkOffset() int64               { return 0 }
func (c *stubClaim) Messages() <-chan *sarama.ConsumerMessage { return c.messages }

type blockingReceiver struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int64
	once    sync.Once
}

func (p *blockingReceiver) Receive(context.Context, txrelay.Position, *cloudevents.Event) error {
	p.calls.Add(1)
	p.once.Do(func() { close(p.started) })
	<-p.release
	return nil
}

func TestConsumeClaimStopsIntakeButDrainsCurrentMessage(t *testing.T) {
	first := newConsumerMessage(t, "event-1")
	second := newConsumerMessage(t, "event-2")
	messages := make(chan *sarama.ConsumerMessage, 2)
	messages <- first
	messages <- second

	sessionCtx, cancel := context.WithCancel(context.Background())
	session := &stubSession{ctx: sessionCtx}
	processor := &blockingReceiver{started: make(chan struct{}), release: make(chan struct{})}
	handler := &groupHandler{
		messageTimeout: time.Second,
		receiver:       processor,
		logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	done := make(chan error, 1)
	go func() {
		done <- handler.ConsumeClaim(session, &stubClaim{messages: messages})
	}()

	select {
	case <-processor.started:
	case <-time.After(time.Second):
		t.Fatal("first message did not start")
	}
	// Simulate SIGTERM while the first message is in flight. A prefetched
	// second message must not start after cancellation.
	cancel()
	close(processor.release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ConsumeClaim: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ConsumeClaim did not stop after session cancellation")
	}
	if calls := processor.calls.Load(); calls != 1 {
		t.Fatalf("processed %d messages after cancellation, want 1", calls)
	}
	if marked := session.markedCount(); marked != 1 {
		t.Fatalf("marked %d messages, want 1", marked)
	}
}

func newConsumerMessage(t *testing.T, eventID string) *sarama.ConsumerMessage {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"specversion":     "1.0",
		"id":              eventID,
		"source":          "/identity",
		"type":            "identity.test.event.v1",
		"subject":         "uid-1",
		"time":            time.Now().UTC().Format(time.RFC3339Nano),
		"datacontenttype": "application/json",
		"data":            map[string]string{"uid": "uid-1"},
	})
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	producerMessage := &sarama.ProducerMessage{}
	bindingMessage := kafka_sarama.NewMessage(payload, "application/cloudevents+json", nil)
	if err := kafka_sarama.WriteProducerMessage(context.Background(), bindingMessage, producerMessage); err != nil {
		t.Fatalf("write producer message: %v", err)
	}
	var key []byte
	if producerMessage.Key != nil {
		key, err = producerMessage.Key.Encode()
		if err != nil {
			t.Fatalf("encode key: %v", err)
		}
	}
	value, err := producerMessage.Value.Encode()
	if err != nil {
		t.Fatalf("encode value: %v", err)
	}
	headers := make([]*sarama.RecordHeader, 0, len(producerMessage.Headers))
	for index := range producerMessage.Headers {
		headers = append(headers, &producerMessage.Headers[index])
	}
	return &sarama.ConsumerMessage{
		Topic:     "topic",
		Partition: 0,
		Offset:    1,
		Key:       key,
		Value:     value,
		Headers:   headers,
	}
}

type receiverFunc func(context.Context, txrelay.Position, *cloudevents.Event) error

func (f receiverFunc) Receive(ctx context.Context, p txrelay.Position, event *cloudevents.Event) error {
	return f(ctx, p, event)
}

func TestOffsetMarkedOnlyAfterReceiptCommit(t *testing.T) {
	session := &stubSession{ctx: t.Context()}
	message := newConsumerMessage(t, "event-1")
	failure := errors.New("inbox commit failed")
	receiver := receiverFunc(func(_ context.Context, position txrelay.Position, event *cloudevents.Event) error {
		if position.Protocol != "kafka" || position.Destination != message.Topic ||
			position.Sequence == nil || *position.Sequence != uint64(message.Offset) || event.ID() != "event-1" || session.markedCount() != 0 {
			t.Fatal("offset marked early or record metadata changed")
		}
		return failure
	})
	handler := &groupHandler{receiver: receiver, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := handler.handleMessage(session, message); !errors.Is(err, failure) || session.markedCount() != 0 {
		t.Fatalf("failed commit: %v, marks=%d", err, session.markedCount())
	}
	failure = nil
	if err := handler.handleMessage(session, message); err != nil || session.markedCount() != 1 {
		t.Fatalf("successful commit: %v, marks=%d", err, session.markedCount())
	}
}

func TestMessageIdentityAndStructuredData(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		duplicate  bool
		want       string
	}{
		{"vendor JSON", `"datacontenttype":"application/order+json","data":{"amount":1}`, false, `{"amount":1}`},
		{"duplicate ID", `"id":"second"`, false, ""},
		{"binary duplicate ID", "", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := &sarama.ConsumerMessage{Topic: "orders", Headers: []*sarama.RecordHeader{{Key: []byte("content-type"), Value: []byte("application/cloudevents+json")}}}
			msg.Value = []byte(`{"specversion":"1.0","type":"test","source":"/orders","id":"one",` + tc.body + `}`)
			if tc.duplicate {
				msg.Headers = nil
				for _, pair := range [][2]string{{"ce_specversion", "1.0"}, {"ce_type", "test"}, {"ce_source", "/orders"}, {"ce_id", "one"}, {"Ce_Id", "two"}} {
					msg.Headers = append(msg.Headers, &sarama.RecordHeader{Key: []byte(pair[0]), Value: []byte(pair[1])})
				}
				msg.Value = nil
			}
			h := groupHandler{receiver: receiverFunc(func(_ context.Context, _ txrelay.Position, e *cloudevents.Event) error {
				if tc.want == "" {
					if e != nil {
						t.Errorf("accepted ambiguous event %q", e.ID())
					}
				} else if e == nil || string(e.Data()) != tc.want {
					t.Errorf("lost payload: %v", e)
				}
				return nil
			})}
			if err := h.handleMessage(&stubSession{ctx: t.Context()}, msg); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestForceStopBeforeReceipt(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	h := groupHandler{hardCtx: ctx, receiver: receiverFunc(func(context.Context, txrelay.Position, *cloudevents.Event) error {
		t.Error("started after ForceStop")
		return nil
	})}
	session := &stubSession{ctx: t.Context()}
	if err := h.handleMessage(session, newConsumerMessage(t, "a")); !errors.Is(err, context.Canceled) || session.markedCount() != 0 {
		t.Fatalf("marks=%d err=%v", session.markedCount(), err)
	}
}

func TestTopicMissingEvent(t *testing.T) {
	if err := new(Producer).Topic("orders")(t.Context(), txrelay.Delivery{}); err == nil {
		t.Fatal("accepted missing event")
	}
}
