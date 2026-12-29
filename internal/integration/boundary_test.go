package integration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/soyacen/txrelay"
	"github.com/soyacen/txrelay/sqltx"
)

func TestQueueBoundaries(t *testing.T) {
	t.Run("mysql", func(t *testing.T) { checkBoundaries(t, mysqlFixture) })
	t.Run("postgres", func(t *testing.T) { checkBoundaries(t, postgresFixture) })
}

func checkBoundaries(t *testing.T, setup func(*testing.T) Fixture) {
	t.Run("payload", func(t *testing.T) { checkPayloadPrecision(t, setup(t)) })
	t.Run("fencing", func(t *testing.T) { checkExactToken(t, setup(t)) })
	t.Run("batch token swap", func(t *testing.T) { checkBatchTokenSwap(t, setup(t)) })
	t.Run("management", func(t *testing.T) { checkManagementRollback(t, setup(t)) })
	t.Run("nested lost claim rollback", func(t *testing.T) { checkNestedHandlerRollback(t, setup(t), txrelay.ErrClaimLost) })
	t.Run("nested handler rollback", func(t *testing.T) { checkNestedHandlerRollback(t, setup(t), errors.New("nested transaction failed")) })
}

func checkPayloadPrecision(t *testing.T, f Fixture) {
	inbox, err := f.Inbox("billing")
	if err != nil {
		t.Fatal(err)
	}
	const data = `{"amount":12345678901234567890.12345678,"large":1e99999}`
	event := CloudEvent("/orders", "precision")
	event.SetDataContentType("application/json")
	event.DataEncoded = []byte(data)
	if err := sqltx.WithTx(t.Context(), f.DB, func(ctx context.Context) error {
		return f.Enqueue(ctx, event, []byte("order"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := inbox.Receive(t.Context(), txrelay.Receipt{Event: event, Position: txrelay.Position{Protocol: "amqp", Destination: "orders"}}); err != nil {
		t.Fatal(err)
	}
	for _, q := range []Queue{f.Outbox, inbox} {
		if got := string(mustClaim(t, q).Event.Data()); got != data {
			t.Errorf("payload changed to %q", got)
		}
	}
}

func checkExactToken(t *testing.T, f Fixture) {
	enqueue(t, f, "key", "first")
	job := mustClaim(t, f.Outbox)
	job.Token += " "
	if err := f.Outbox.Complete(t.Context(), job, func(context.Context, txrelay.Delivery) error {
		t.Error("published with wrong token")
		return nil
	}); !errors.Is(err, txrelay.ErrClaimLost) {
		t.Fatalf("invalid token: %v", err)
	}
}

func checkBatchTokenSwap(t *testing.T, f Fixture) {
	enqueue(t, f, "a", "first")
	enqueue(t, f, "b", "second")
	jobs, err := f.Outbox.Claim(t.Context(), 2, time.Minute, 3)
	if err != nil || len(jobs) != 2 {
		t.Fatalf("claim: %v, %v", jobs, err)
	}
	swapped := jobs[0]
	swapped.Token = jobs[1].Token
	if err := f.Outbox.Fail(t.Context(), swapped, 0, true); !errors.Is(err, txrelay.ErrClaimLost) {
		t.Fatalf("marked another claim dead: %v", err)
	}
	for _, job := range jobs {
		if err := f.Outbox.Complete(t.Context(), job, func(context.Context, txrelay.Delivery) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
}

func checkManagementRollback(t *testing.T, f Fixture) {
	q := f.Outbox
	enqueue(t, f, "key", "first")
	job := mustClaim(t, q)
	if err := q.Fail(t.Context(), job, 0, true); err != nil {
		t.Fatal(err)
	}
	f.DB.SetMaxOpenConns(1)
	for _, action := range []struct {
		run     func(context.Context, uint64) error
		pending uint64
	}{{q.RetryDead, 1}, {q.SkipDead, 0}} {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		rollback := errors.New("rollback")
		err := sqltx.WithTx(ctx, f.DB, func(ctx context.Context) error {
			if err := action.run(ctx, job.ID); err != nil {
				return err
			}
			stats, err := q.Stats(ctx)
			if err != nil {
				return err
			}
			if stats.Dead != 0 || stats.Pending != action.pending {
				t.Errorf("unexpected stats %+v", stats)
			}
			letters, err := q.Dead(ctx, 0, 10)
			if err != nil {
				return err
			}
			if len(letters) != 0 {
				t.Errorf("unexpected dead letters %+v", letters)
			}
			return rollback
		})
		cancel()
		if !errors.Is(err, rollback) {
			t.Fatalf("management operation: %v", err)
		}
		if letters, err := q.Dead(t.Context(), 0, 10); err != nil || len(letters) != 1 || letters[0].ID != job.ID {
			t.Fatalf("rollback lost letter %+v, %v", letters, err)
		}
	}
}

func checkNestedHandlerRollback(t *testing.T, f Fixture, failure error) {
	inbox, err := f.Inbox("orders")
	if err != nil {
		t.Fatal(err)
	}
	if err := inbox.Receive(t.Context(), txrelay.Receipt{Event: CloudEvent("/orders", "input"), Position: txrelay.Position{Protocol: "amqp", Destination: "orders"}}); err != nil {
		t.Fatal(err)
	}
	worker, err := txrelay.NewWorker(inbox, func(ctx context.Context, _ txrelay.Delivery) error {
		err := sqltx.WithTx(ctx, f.DB, func(ctx context.Context) error {
			tx, _ := sqltx.TxFromContext(ctx, f.DB)
			if _, err := tx.ExecContext(ctx, f.RecordEffect, "input"); err != nil {
				return err
			}
			if err := f.Enqueue(ctx, CloudEvent("/orders", "output"), []byte("order")); err != nil {
				return err
			}
			return failure
		})
		if !errors.Is(err, failure) {
			t.Errorf("nested error: %v", err)
		}
		return nil // The handler accidentally swallowed the nested error.
	}, txrelay.Options{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := worker.Drain(t.Context()); err != nil || n != 1 {
		t.Fatalf("drain: %d, %v", n, err)
	}
	var count int
	if err := f.DB.Get(&count, "SELECT (SELECT COUNT(*) FROM effects) + (SELECT COUNT(*) FROM outbox_events)"); err != nil || count != 0 {
		t.Errorf("partial writes: %d, %v", count, err)
	}
	if stats, err := inbox.Stats(t.Context()); err != nil || stats.Dead != 1 {
		t.Errorf("inbox: %+v, %v", stats, err)
	}
}

func TestInboxLateSequenceWaitsForActiveLease(t *testing.T) {
	for name, setup := range map[string]func(*testing.T) Fixture{"mysql": mysqlFixture, "postgres": postgresFixture} {
		t.Run(name, func(t *testing.T) {
			inbox, err := setup(t).Inbox("orders")
			if err != nil {
				t.Fatal(err)
			}
			receive := func(seq uint64, id string) {
				pos := txrelay.Position{Protocol: "kafka", Destination: "orders", Key: []byte("k"), Sequence: &seq}
				if err := inbox.Receive(t.Context(), txrelay.Receipt{Position: pos, Event: CloudEvent("/orders", id)}); err != nil {
					t.Fatal(err)
				}
			}
			receive(2, "second")
			active := mustClaim(t, inbox)
			receive(1, "first")
			if jobs, err := inbox.Claim(t.Context(), 5, time.Minute, 5); err != nil || len(jobs) != 0 {
				t.Fatalf("same key claimed twice: %v, %v", jobs, err)
			}
			if err := inbox.Complete(t.Context(), active, func(context.Context, txrelay.Delivery) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if got := mustClaim(t, inbox).Event.ID(); got != "first" {
				t.Fatal(got)
			}
		})
	}
}
