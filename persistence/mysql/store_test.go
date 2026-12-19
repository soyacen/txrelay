package mysql

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/jmoiron/sqlx"
	"github.com/soyacen/txrelay"
	queuecommon "github.com/soyacen/txrelay/persistence/internal/queue"
	"github.com/soyacen/txrelay/sqltx"
)

func mockDB(t *testing.T) (*sqlx.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
		_ = db.Close()
	})
	return sqlx.NewDb(db, "mysql"), mock
}

func cloudEvent(source, id string) *cloudevents.Event {
	event := cloudevents.NewEvent()
	event.SetID(id)
	event.SetSource(source)
	event.SetType("order.created.v1")
	return &event
}

func TestEnqueueRequiresMatchingTransaction(t *testing.T) {
	db, mock := mockDB(t)
	otherDB, _ := mockDB(t)
	event := cloudEvent("/test", "external-id")
	if err := NewStore(db).Enqueue(t.Context(), event, []byte("key")); !errors.Is(err, sqltx.ErrTransactionRequired) {
		t.Fatalf("enqueue without transaction: %v", err)
	}

	mock.ExpectBegin()
	mock.ExpectRollback()
	err := sqltx.WithTx(t.Context(), db, func(ctx context.Context) error {
		if _, ok := sqltx.TxFromContext(ctx, otherDB); ok {
			t.Fatal("transaction leaked to other pool")
		}
		return NewStore(otherDB).Enqueue(ctx, event, []byte("key"))
	})
	if !errors.Is(err, sqltx.ErrTransactionRequired) {
		t.Fatalf("enqueue on wrong pool: %v", err)
	}
}

func TestEnqueueRollsBackBusinessWritesAndPostCommit(t *testing.T) {
	db, mock := mockDB(t)
	failure := errors.New("outbox insert failed")
	mock.ExpectBegin()
	mock.ExpectExec("UPDATE orders").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO outbox_streams").WithArgs([]byte("order")).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("INSERT INTO outbox_events").WithArgs("/test", "some-id", sqlmock.AnyArg(), []byte("order")).WillReturnError(failure)
	mock.ExpectRollback()
	var notified bool
	err := sqltx.WithTx(t.Context(), db, func(ctx context.Context) error {
		tx, _ := sqltx.TxFromContext(ctx, db)
		if _, err := tx.ExecContext(ctx, "UPDATE orders SET status = 1"); err != nil {
			return err
		}
		return sqltx.WithTx(ctx, db, func(ctx context.Context) error {
			sqltx.AfterCommit(ctx, db, func() { notified = true })
			return NewStore(db).Enqueue(ctx, cloudEvent("/test", "some-id"), []byte("order"))
		})
	})
	if !errors.Is(err, failure) || notified {
		t.Fatalf("failed write returned %v, notified=%v", err, notified)
	}
	mock.ExpectBegin()
	mock.ExpectCommit()
	if err := sqltx.WithTx(t.Context(), db, func(ctx context.Context) error {
		sqltx.AfterCommit(ctx, db, func() { notified = true })
		return nil
	}); err != nil || !notified {
		t.Fatalf("committed write returned %v, notified=%v", err, notified)
	}
}

func TestInboxWorkerRollsBackAndRejectsStaleClaim(t *testing.T) {
	db, mock := mockDB(t)
	inbox, err := NewStore(db).Inbox("orders")
	if err != nil {
		t.Fatal(err)
	}
	job := txrelay.Delivery{ID: 4, Token: "old"}
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT id FROM event_consumer_receipts.*FOR UPDATE").
		WithArgs("orders", uint64(4)).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(4))
	mock.ExpectQuery("SELECT id FROM event_consumer_receipts").
		WithArgs("orders", uint64(4), queuecommon.Leased, "old").WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(4))
	mock.ExpectExec("UPDATE orders").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectRollback()
	failure := errors.New("handler failure")
	err = inbox.Complete(t.Context(), job, func(ctx context.Context, _ txrelay.Delivery) error {
		tx, _ := sqltx.TxFromContext(ctx, db)
		if _, err := tx.ExecContext(ctx, "UPDATE orders SET status = 1"); err != nil {
			return err
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT id FROM event_consumer_receipts.*FOR UPDATE").
		WithArgs("orders", uint64(4)).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(4))
	mock.ExpectQuery("SELECT id FROM event_consumer_receipts").WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectRollback()
	err = inbox.Complete(t.Context(), job, func(context.Context, txrelay.Delivery) error {
		t.Fatal("stale handler executed")
		return nil
	})
	if !errors.Is(err, txrelay.ErrClaimLost) {
		t.Fatal(err)
	}
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT id FROM event_consumer_receipts.*FOR UPDATE").
		WithArgs("orders", uint64(4)).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(4))
	mock.ExpectExec("UPDATE event_consumer_receipts").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()
	if err := inbox.Fail(t.Context(), job, time.Second, false); !errors.Is(err, txrelay.ErrClaimLost) {
		t.Fatal(err)
	}
}

func TestOutboxRecordsAcknowledgementAfterDeadlineWhileLeaseIsValid(t *testing.T) {
	for _, tc := range []struct {
		name     string
		affected int64
		want     error
	}{
		{name: "valid lease", affected: 1},
		{name: "lost lease", want: txrelay.ErrClaimLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock := mockDB(t)
			outbox := NewStore(db).Outbox()
			delivery := txrelay.Delivery{ID: 4, Token: "claim"}
			mock.ExpectQuery("SELECT id FROM outbox_events").
				WithArgs(delivery.ID, queuecommon.Leased, delivery.Token).
				WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(delivery.ID))
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT id FROM outbox_events.*FOR UPDATE").WithArgs(delivery.ID).
				WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(delivery.ID))
			mock.ExpectExec("UPDATE outbox_events.*lease_token = .*lease_until > UTC_TIMESTAMP").
				WithArgs(queuecommon.Done, delivery.ID, queuecommon.Leased, delivery.Token).
				WillReturnResult(sqlmock.NewResult(0, tc.affected))
			if tc.want == nil {
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}

			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			err := outbox.Complete(ctx, delivery, func(context.Context, txrelay.Delivery) error {
				cancel(context.DeadlineExceeded)
				return nil
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("complete after worker deadline: got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestOutboxDeadLettersIncludeEventIdentity(t *testing.T) {
	db, mock := mockDB(t)
	outbox := NewStore(db).Outbox()
	mock.ExpectQuery("SELECT .* FROM outbox_events AS candidate").
		WithArgs(queuecommon.Dead, uint64(0), 10).
		WillReturnRows(sqlmock.NewRows([]string{"id", "payload", "attempts", "partition_key", "last_error"}).
			AddRow(7, []byte(`{"source":"/orders","id":"order-7","type":"order.created.v1"}`), 3, []byte("key"), "attempt_failed"))
	letters, err := outbox.Dead(t.Context(), 0, 10)
	if err != nil || len(letters) != 1 {
		t.Fatalf("dead letters: %v, %v", letters, err)
	}
	letter := letters[0]
	if !letter.Replayable || letter.EventSource != "/orders" || letter.EventID != "order-7" || letter.EventType != "order.created.v1" {
		t.Fatalf("dead letter identity: %+v", letter)
	}
}

func TestDeadLettersRemainScopedToConsumer(t *testing.T) {
	db, mock := mockDB(t)
	inbox, err := NewStore(db).Inbox("orders")
	if err != nil {
		t.Fatal(err)
	}
	mock.ExpectExec("UPDATE event_consumer_receipts").
		WithArgs(queuecommon.Pending, "orders", uint64(10), queuecommon.Dead).WillReturnResult(sqlmock.NewResult(0, 1))
	if err := inbox.RetryDead(t.Context(), 10); err != nil {
		t.Fatal(err)
	}
	mock.ExpectExec("UPDATE event_consumer_receipts").
		WithArgs(queuecommon.Skipped, "orders", uint64(11), queuecommon.Dead).WillReturnResult(sqlmock.NewResult(0, 1))
	if err := inbox.SkipDead(t.Context(), 11); err != nil {
		t.Fatal(err)
	}
	mock.ExpectExec("UPDATE event_consumer_receipts").
		WithArgs(queuecommon.Pending, "orders", uint64(12), queuecommon.Dead).WillReturnResult(sqlmock.NewResult(0, 0))
	if err := inbox.RetryDead(t.Context(), 12); !errors.Is(err, txrelay.ErrNotDead) {
		t.Fatal(err)
	}
}

func TestInboxPreservesFirstReceipt(t *testing.T) {
	db, mock := mockDB(t)
	inbox, err := NewStore(db).Inbox("orders")
	if err != nil {
		t.Fatal(err)
	}
	position := txrelay.Position{Protocol: "kafka", Destination: "orders", Partition: 1, Sequence: new(uint64(2)), Key: []byte("key")}
	key := sha256.Sum256(position.Key)
	for _, result := range []int64{1, 0} {
		mock.ExpectBegin()
		mock.ExpectExec("INSERT INTO event_consumer_receipts.*ON DUPLICATE KEY UPDATE id = id").
			WithArgs("orders", "/orders", "non-uuid", "kafka", "orders", 1, 2, 2, []byte("key"), key[:],
				sqlmock.AnyArg(), nil, queuecommon.Pending, nil, queuecommon.Pending).WillReturnResult(sqlmock.NewResult(0, result))
		mock.ExpectCommit()
		if err := inbox.Receive(t.Context(), txrelay.Receipt{Position: position, Event: cloudEvent("/orders", "non-uuid")}); err != nil {
			t.Fatal(err)
		}
	}
}
