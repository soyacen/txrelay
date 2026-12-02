package postgressql

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/jmoiron/sqlx"
	"github.com/soyacen/txrelay"
	"github.com/soyacen/txrelay/sqltx"
)

func mockDB(t *testing.T) (*sqlx.DB, sqlmock.Sqlmock) {
	t.Helper()
	raw, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = raw.Close()
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
	})
	return sqlx.NewDb(raw, "pgx"), mock
}

func TestEnqueueRequiresPoolTransactionAndPropagatesInsertError(t *testing.T) {
	db, mock := mockDB(t)
	store := NewStore(db)
	event := cloudevents.NewEvent()
	event.SetSource("/test")
	event.SetID("example")
	event.SetType("test.created")
	if err := store.Enqueue(t.Context(), &event, []byte("key")); !errors.Is(err, sqltx.ErrTransactionRequired) {
		t.Fatalf("without transaction: %v", err)
	}

	failure := errors.New("injected outbox failure")
	mock.ExpectBegin()
	mock.ExpectExec("UPDATE effects").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("WITH stream AS .*INSERT INTO outbox_events").WillReturnError(failure)
	mock.ExpectRollback()
	err := sqltx.WithTx(t.Context(), db, func(ctx context.Context) error {
		tx, _ := sqltx.TxFromContext(ctx, db)
		if _, err := tx.ExecContext(ctx, "UPDATE effects SET applied = 2"); err != nil {
			return err
		}
		sqltx.AfterCommit(ctx, db, func() { t.Error("callback ran on rollback") })
		return store.Enqueue(ctx, &event, []byte("key"))
	})
	if !errors.Is(err, failure) {
		t.Fatalf("enqueue: %v", err)
	}
}

func TestCompleteRecordsLateAcknowledgementUnderOriginalClaim(t *testing.T) {
	for _, affected := range []int64{0, 1} {
		db, mock := mockDB(t)
		outbox := NewStore(db).Outbox()
		delivery := txrelay.Delivery{ID: 4, Token: "original"}
		mock.ExpectQuery("SELECT id FROM outbox_events.*lease_until > clock_timestamp").
			WithArgs(int64(4), int64(2), "original").WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(4))
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT id FROM outbox_events.*FOR UPDATE").
			WithArgs(int64(4)).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(4))
		mock.ExpectExec("UPDATE outbox_events.*lease_until > clock_timestamp").
			WithArgs(int64(3), int64(4), int64(2), "original").WillReturnResult(sqlmock.NewResult(0, affected))
		var want error
		if affected == 1 {
			mock.ExpectCommit()
		} else {
			mock.ExpectRollback()
			want = txrelay.ErrClaimLost
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		err := outbox.Complete(ctx, delivery, func(context.Context, txrelay.Delivery) error {
			cancel(context.DeadlineExceeded)
			return nil
		})
		cancel(nil)
		if !errors.Is(err, want) {
			t.Fatalf("affected=%d got %v, want %v", affected, err, want)
		}
	}
}

func TestInboxRejectsExpiredClaimAfterTakingRowLock(t *testing.T) {
	db, mock := mockDB(t)
	inbox, err := NewStore(db).Inbox("orders")
	if err != nil {
		t.Fatal(err)
	}
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT id FROM event_consumer_receipts.*FOR UPDATE").
		WithArgs([]byte("orders"), int64(4)).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(4))
	mock.ExpectQuery("SELECT id FROM event_consumer_receipts.*lease_until > clock_timestamp").
		WithArgs([]byte("orders"), int64(4), int64(2), "stale").WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectRollback()
	err = inbox.Complete(t.Context(), txrelay.Delivery{ID: 4, Token: "stale"}, func(context.Context, txrelay.Delivery) error {
		t.Fatal("expired handler ran")
		return nil
	})
	if !errors.Is(err, txrelay.ErrClaimLost) {
		t.Fatal(err)
	}
	if err := inbox.RetryDead(t.Context(), math.MaxUint64); !errors.Is(err, txrelay.ErrNotDead) {
		t.Fatal(err)
	}
	if jobs, err := inbox.Claim(t.Context(), 1, time.Microsecond, 1); err == nil || len(jobs) != 0 {
		t.Fatalf("invalid lease returned %v, %v", jobs, err)
	}
}
