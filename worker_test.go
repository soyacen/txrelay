package txrelay

import (
	"context"
	"errors"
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
