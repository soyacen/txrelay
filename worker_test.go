package txrelay

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
)

type queueStub struct {
	job       Delivery
	dead      bool
	delay     time.Duration
	recovered int
}

func (s *queueStub) Claim(context.Context, int, time.Duration, int) ([]Delivery, error) {
	return []Delivery{s.job}, nil
}
func (s *queueStub) Complete(ctx context.Context, job Delivery, handle HandleFunc) error {
	return handle(ctx, job)
}
func (s *queueStub) Fail(_ context.Context, _ Delivery, retry time.Duration, dead bool) error {
	s.delay, s.dead = retry, dead
	return nil
}
func (s *queueStub) Recover(context.Context, int, int) (int64, error) {
	s.recovered++
	return 1, nil
}
func (s *queueStub) Stats(context.Context) (Stats, error) { return Stats{Dead: 1}, nil }

func TestWorkerRetriesAndReconciles(t *testing.T) {
	queue := &queueStub{job: Delivery{ID: 1, Attempts: 2}}
	var businessRuns int
	worker, err := NewWorker(queue, func(context.Context, Delivery) error {
		return errors.New("retryable failure")
	}, Options{
		MaxAttempts: 3, RetryBase: time.Second, RetryMax: 3 * time.Second,
		ReconcileBusiness: func(context.Context) error { businessRuns++; return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Drain(t.Context()); err != nil || queue.dead || queue.delay != 2*time.Second {
		t.Fatalf("retry: %v, dead %v, delay %v", err, queue.dead, queue.delay)
	}
	queue.job.Attempts = 3
	if _, err := worker.Drain(t.Context()); err != nil || !queue.dead || queue.delay != 3*time.Second {
		t.Fatalf("dead: %v, dead %v, delay %v", err, queue.dead, queue.delay)
	}
	for range 2 {
		if stats, err := worker.Reconcile(t.Context()); err != nil || stats.Dead != 1 {
			t.Fatalf("reconcile: %+v, %v", stats, err)
		}
	}
	if queue.recovered != 2 || businessRuns != 2 {
		t.Fatalf("recovery calls=%d, business calls=%d", queue.recovered, businessRuns)
	}
}

type receiptStub struct{ receipt Receipt }

func (s *receiptStub) Receive(_ context.Context, receipt Receipt) error {
	s.receipt = receipt
	return nil
}

func TestReceiverClassifiesRecords(t *testing.T) {
	store := &receiptStub{}
	registry, err := NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	receiver := Receiver{Store: store, Handlers: registry}
	position := Position{Protocol: "kafka", Destination: "test", Partition: 2, Sequence: new(uint64(3))}
	if err := receiver.Receive(t.Context(), position, nil); err != nil || store.receipt.Disposition != Invalid || store.receipt.Position.Sequence == nil || *store.receipt.Position.Sequence != 3 {
		t.Fatalf("invalid record: %+v, %v", store.receipt, err)
	}
	event := cloudevents.NewEvent()
	event.SetID("producer-sequence/17")
	event.SetSource("/orders")
	event.SetType("orders.created")
	if err := receiver.Receive(t.Context(), position, &event); err != nil || store.receipt.Disposition != Ignored || store.receipt.Event.ID() != event.ID() {
		t.Fatalf("ignored record: %+v, %v", store.receipt, err)
	}
}

func TestInvalidPayloadBecomesDiagnosticReceipt(t *testing.T) {
	store := &receiptStub{}
	registry, _ := NewRegistry()
	receiver := Receiver{Store: store, Handlers: registry}
	for _, tc := range []struct{ content, id, data string }{
		{"application/json", "first", "{"},
		{"application/order+json", "second", "oops"},
		{"application/json", "third", "\"\xff\""},
		{"application/json", "bad\xff", "{}"},
	} {
		event := cloudevents.NewEvent()
		event.SetID(tc.id)
		event.SetType("orders.created")
		event.SetSource("/orders")
		event.SetDataContentType(tc.content)
		event.DataEncoded = []byte(tc.data)
		err := receiver.Receive(t.Context(), Position{Protocol: "kafka", Destination: "orders"}, &event)
		if err != nil || store.receipt.Disposition != Invalid || store.receipt.Event != nil {
			t.Errorf("invalid %q: disposition %v, err %v", tc.id, store.receipt.Disposition, err)
		}
	}
}

func TestWorkerLeaseAndHandlerFailure(t *testing.T) {
	queue := &queueStub{job: Delivery{Attempts: 1}}
	handle := func(context.Context, Delivery) error { return errors.Join(errors.New("business error"), ErrClaimLost) }
	if _, err := NewWorker(queue, handle, Options{AttemptTimeout: time.Microsecond}); err == nil {
		t.Error("accepted unsupported lease")
	}
	worker, err := NewWorker(queue, handle, Options{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Drain(t.Context()); err != nil || !queue.dead {
		t.Fatalf("handler error mistaken for a lost lease: dead=%v err=%v", queue.dead, err)
	}
}

func TestRegistryMissingEvent(t *testing.T) {
	registry, _ := NewRegistry()
	if err := registry.Handle(t.Context(), Delivery{}); err == nil {
		t.Fatal("missing event accepted")
	}
}

func TestUnrepresentableEventTime(t *testing.T) {
	event := cloudevents.NewEvent()
	event.SetID("future")
	event.SetSource("/orders")
	event.SetType("orders.created")
	for _, timestamp := range []time.Time{
		time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(9999, 12, 31, 23, 30, 0, 0, time.FixedZone("west", -3600)),
	} {
		event.SetTime(timestamp)
		if payload, err := MarshalEvent(&event); err == nil {
			var decoded cloudevents.Event
			t.Fatalf("accepted non-RFC3339 timestamp: %s, decode error: %v", payload, json.Unmarshal(payload, &decoded))
		}
	}
}

func TestWorkerHandlerPanicAndRetryDelay(t *testing.T) {
	queue := &queueStub{job: Delivery{Attempts: 1}}
	worker, err := NewWorker(queue, func(context.Context, Delivery) error { panic("handler failed") }, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Drain(t.Context()); err != nil || queue.dead || queue.delay != time.Second {
		t.Fatalf("panic retry: %+v, %v", queue, err)
	}
	if got := RetryDelay(3, -time.Second, time.Minute); got != 0 {
		t.Fatalf("negative delay: %v", got)
	}
	if got := RetryDelay(64, 1<<62, 1<<63-1); got != 1<<63-1 {
		t.Fatalf("overflow: %v", got)
	}
}

func TestMarshalEventRejectsInvalidExtensionMap(t *testing.T) {
	for _, tc := range []struct {
		name  string
		key   string
		value any
	}{
		{"out of range", "count", int64(1 << 40)},
		{"invalid type", "metadata", map[string]string{"x": "y"}},
		{"reserved id", "id", "overwritten"},
		{"invalid UTF-8", "label", "\xff"},
		{"noncanonical name", "Seed", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := cloudevents.NewEvent()
			event.SetID("original")
			event.SetSource("/orders")
			event.SetType("orders.created")
			event.SetExtension("seed", true)
			event.Context.(*cloudevents.EventContextV1).Extensions[tc.key] = tc.value
			if payload, err := MarshalEvent(&event); err == nil {
				t.Fatalf("accepted invalid extension: %s", payload)
			}
		})
	}
}

func TestMarshalEventNormalizesExtensions(t *testing.T) {
	event := cloudevents.NewEvent()
	event.SetID("one")
	event.SetSource("/orders")
	event.SetType("created")
	event.SetExtension("seed", true)
	u, err := url.Parse("https://example.com/order")
	if err != nil {
		t.Fatal(err)
	}
	event.Context.(*cloudevents.EventContextV1).Extensions["link"] = u
	payload, err := MarshalEvent(&event)
	if err != nil {
		t.Fatal(err)
	}
	var restored cloudevents.Event
	if err := json.Unmarshal(payload, &restored); err != nil || restored.Extensions()["link"] != u.String() {
		t.Fatalf("unreadable extension: %s (%v)", payload, err)
	}
	if event.Extensions()["link"] != u {
		t.Fatal("changed caller context")
	}
}

type expiredAttemptQueue struct{ queueStub }

func (q *expiredAttemptQueue) Complete(ctx context.Context, job Delivery, handle HandleFunc) error {
	// Simulate expiry while the store verifies the lease.
	expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	return handle(expired, job)
}

func TestWorkerSkipsExpiredHandler(t *testing.T) {
	q := &expiredAttemptQueue{}
	worker, err := NewWorker(q, func(context.Context, Delivery) error {
		t.Error("started handler after deadline")
		return nil
	}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Drain(t.Context()); err != nil || q.delay != time.Second {
		t.Fatalf("retry delay %v, error %v", q.delay, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if n, err := worker.Drain(ctx); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled drain: %d, %v", n, err)
	}
}

func TestTypedNilEventContext(t *testing.T) {
	event := cloudevents.Event{Context: (*cloudevents.EventContextV1)(nil)}
	if err := ValidateEvent(&event); err == nil {
		t.Fatal("accepted nil context")
	}
	registry, _ := NewRegistry()
	if err := registry.Handle(t.Context(), Delivery{Event: &event}); err == nil {
		t.Fatal("dispatched nil context")
	}
}
