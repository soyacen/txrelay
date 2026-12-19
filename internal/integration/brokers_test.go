package integration

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/soyacen/txrelay"
)

type brokerPipeline struct {
	publish txrelay.HandleFunc
	reject  txrelay.HandleFunc
	start   func(txrelay.Receiver) (func(context.Context) error, error)
	invalid func(context.Context) error
	ordered bool
}

type receiptStore func(context.Context, txrelay.Receipt) error

func (f receiptStore) Receive(ctx context.Context, receipt txrelay.Receipt) error {
	return f(ctx, receipt)
}

func checkBrokerAcknowledgementGaps(t *testing.T, f Fixture, broker brokerPipeline) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	inbox, err := f.Inbox("orders")
	if err != nil {
		t.Fatal(err)
	}
	registry, err := txrelay.NewRegistry(persistedHandler{db: f.DB, query: f.RecordEffect})
	if err != nil {
		t.Fatal(err)
	}

	enqueue(t, f, "key", "first", "second")
	first := mustClaim(t, f.Outbox)
	// The producer is also a public entry point for raw binary events.
	first.Event.DataEncoded = []byte{0xff, 0, 1}
	if err := f.Outbox.Complete(ctx, first, broker.reject); err == nil {
		t.Fatal("broker failure completed the outbox row")
	}
	if stats, err := f.Outbox.Stats(ctx); err != nil || stats.Leased != 1 || stats.Pending != 1 {
		t.Fatalf("outbox lost the unconfirmed delivery: %+v, %v", stats, err)
	}
	simulateGap := errors.New("lost publisher after broker accepted message")
	if err := f.Outbox.Complete(ctx, first, func(ctx context.Context, delivery txrelay.Delivery) error {
		if err := broker.publish(ctx, delivery); err != nil {
			return err
		}
		return simulateGap
	}); !errors.Is(err, simulateGap) {
		t.Fatalf("publish before simulating confirmation gap: %v", err)
	}
	if err := f.Outbox.Complete(ctx, first, broker.publish); err != nil {
		t.Fatal(err)
	}
	second := mustClaim(t, f.Outbox)
	second.Event.SetDataContentType("Application/JSON")
	second.Event.DataEncoded = []byte(`{"value":1}`)
	if err := f.Outbox.Complete(ctx, second, broker.publish); err != nil {
		t.Fatal(err)
	}
	if err := broker.invalid(ctx); err != nil {
		t.Fatal(err)
	}

	var deliveries atomic.Int32
	var overtook atomic.Bool
	databaseDown := errors.New("simulated inbox outage before commit")
	ackGap := errors.New("simulated failure after inbox committed")
	receiver := txrelay.Receiver{Handlers: registry, Store: receiptStore(func(ctx context.Context, receipt txrelay.Receipt) error {
		if receipt.Event != nil {
			switch receipt.Event.ID() {
			case "first":
				if !bytes.Equal(receipt.Event.Data(), []byte{0xff, 0, 1}) {
					t.Error("producer changed binary event data")
				}
				attempt := deliveries.Add(1)
				if attempt == 1 {
					return databaseDown
				}
				if attempt == 2 {
					if err := inbox.Receive(ctx, receipt); err != nil {
						return err
					}
					return ackGap
				}
			case "second":
				if receipt.Event.DataContentType() != "Application/JSON" || string(receipt.Event.Data()) != `{"value":1}` {
					t.Error("producer changed mixed-case JSON event")
				}
				if broker.ordered && deliveries.Load() < 3 {
					overtook.Store(true)
				}
			}
		}
		return inbox.Receive(ctx, receipt)
	})}
	runCtx, stop := context.WithCancel(ctx)
	replicas := 1
	if broker.ordered {
		replicas = 2
	}
	done := make(chan error, replicas)
	started := 0
	defer func() {
		stop()
		timeout := time.After(10 * time.Second)
		for range started {
			select {
			case err := <-done:
				if err != nil {
					t.Error(err)
				}
			case <-timeout:
				t.Error("consumer failed to shut down")
				return
			}
		}
	}()
	for range replicas {
		run, err := broker.start(receiver)
		if err != nil {
			t.Fatal(err)
		}
		go func() { done <- run(runCtx) }()
		started++
	}

	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		stats, err := inbox.Stats(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if stats.Pending == 2 && stats.Dead == 1 && deliveries.Load() >= 4 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("did not receive and deduplicate deliveries: %+v, first deliveries=%d", stats, deliveries.Load())
		case <-ticker.C:
		}
	}
	if overtook.Load() {
		t.Fatal("JetStream advanced past a delivery that still needed to be retried")
	}
	dead, err := inbox.Dead(ctx, 0, 10)
	if err != nil || len(dead) != 1 || dead[0].Replayable || (dead[0].Position.Sequence != nil) != broker.ordered {
		t.Fatalf("invalid message was not retained with its broker position: %+v, %v", dead, err)
	}

	var handled []string
	worker, err := txrelay.NewWorker(inbox, func(ctx context.Context, delivery txrelay.Delivery) error {
		handled = append(handled, delivery.Event.ID())
		return registry.Handle(ctx, delivery)
	}, txrelay.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		for {
			n, err := worker.Drain(ctx)
			if err != nil || n > 1 {
				t.Fatalf("apply one event in the ordered stream: %d, %v", n, err)
			}
			if n == 1 {
				break
			}
			// A concurrent duplicate receipt may still hold the head row
			// lock. SKIP LOCKED temporarily returns no claim in that case.
			select {
			case <-ctx.Done():
				t.Fatalf("waiting for the next claim: %v", ctx.Err())
			case <-ticker.C:
			}
		}
	}
	if broker.ordered && !reflect.DeepEqual(handled, []string{"first", "second"}) {
		t.Fatalf("JetStream handler order = %v", handled)
	}
	for _, id := range []string{"first", "second"} {
		var applied int
		if err := f.DB.GetContext(ctx, &applied, f.DB.Rebind("SELECT applied FROM effects WHERE id = ?"), id); err != nil || applied != 1 {
			t.Fatalf("event %s applied %d times, error %v", id, applied, err)
		}
	}
}

func TestInboxSequences(t *testing.T) {
	for _, db := range []struct {
		name  string
		setup func(*testing.T) Fixture
	}{{"MySQL", mysqlFixture}, {"PostgreSQL", postgresFixture}} {
		t.Run(db.name, func(t *testing.T) {
			checkInboxSequences(t, db.setup(t))
		})
	}
}

func checkInboxSequences(t *testing.T, f Fixture) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	inbox, err := f.Inbox("orders")
	if err != nil {
		t.Fatal(err)
	}
	position := txrelay.Position{Protocol: "amqp", Destination: "/queues/orders", Key: []byte("same")}
	receive := func(id string, position txrelay.Position) error {
		return inbox.Receive(ctx, txrelay.Receipt{Position: position, Event: CloudEvent("/orders", id)})
	}
	if err := receive("dead head", position); err != nil {
		t.Fatal(err)
	}
	head := mustClaim(t, inbox)
	if head.Position.Sequence != nil {
		t.Fatal("AMQP receipt has a broker sequence")
	}
	if err := inbox.Fail(ctx, head, 0, true); err != nil {
		t.Fatal(err)
	}

	lock, err := f.DB.BeginTxx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	var locked int
	if err := lock.GetContext(ctx, &locked, "SELECT 1 FROM inbox_streams FOR UPDATE"); err != nil {
		t.Fatal(err)
	}

	started, results := make(chan struct{}, 2), make(chan error, 2)
	for _, id := range []string{"next A", "next B"} {
		go func() {
			started <- struct{}{}
			results <- receive(id, position)
		}()
	}
	<-started
	<-started

	independent := position
	independent.Protocol = "nats_jetstream"
	independent.Sequence = new(^uint64(0))
	if err := receive("another protocol", independent); err != nil {
		t.Fatal(err)
	}
	if err := receive("duplicate position", independent); err != nil {
		t.Fatal(err)
	}
	job := mustClaim(t, inbox)
	if job.Event.ID() != "another protocol" || job.Position.Sequence == nil || *job.Position.Sequence != *independent.Sequence {
		t.Fatalf("broker range, namespace or duplicate mismatch: %+v", job)
	}
	finish := func(context.Context, txrelay.Delivery) error { return nil }
	if err := inbox.Complete(ctx, job, finish); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-results:
		t.Fatalf("same-key receipt bypassed the transaction lock: %v", err)
	default:
	}
	if err := lock.Commit(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if jobs, err := inbox.Claim(ctx, 5, time.Minute, 5); err != nil || len(jobs) != 0 {
		t.Fatalf("dead head did not block same-key successors: %+v, %v", jobs, err)
	}
	if err := inbox.SkipDead(ctx, head.ID); err != nil {
		t.Fatal(err)
	}
	var order []string
	if err := f.DB.SelectContext(ctx, &order, f.DB.Rebind("SELECT event_id FROM event_consumer_receipts WHERE protocol = ? ORDER BY stream_sequence"), "amqp"); err != nil {
		t.Fatal(err)
	}
	if len(order) != 3 || order[0] != "dead head" {
		t.Fatalf("durable allocation order: %v", order)
	}
	for _, id := range order[1:] {
		job := mustClaim(t, inbox)
		if job.Event.ID() != id {
			t.Fatalf("claimed %q before %q", job.Event.ID(), id)
		}
		if err := inbox.Complete(ctx, job, finish); err != nil {
			t.Fatal(err)
		}
	}
}
