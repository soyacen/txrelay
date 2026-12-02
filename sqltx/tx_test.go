package sqltx

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
)

func mockPool(t *testing.T) (*sqlx.DB, sqlmock.Sqlmock) {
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
	return sqlx.NewDb(raw, "sqlmock"), mock
}

func TestWithTxSharesPoolAndRunsCommitCallbacksInOrder(t *testing.T) {
	db, mock := mockPool(t)
	other, _ := mockPool(t)
	mock.ExpectBegin()
	mock.ExpectCommit()
	var called []string
	err := WithTx(t.Context(), db, func(ctx context.Context) error {
		tx, exists := TxFromContext(ctx, db)
		if !exists {
			t.Fatal("missing transaction")
		}
		if _, exists := TxFromContext(ctx, other); exists {
			t.Fatal("transaction leaked to another pool")
		}
		AfterCommit(ctx, other, func() { called = append(called, "immediate") })
		AfterCommit(ctx, db, func() { called = append(called, "outer") })
		return WithTx(ctx, db, func(ctx context.Context) error {
			if nested, _ := TxFromContext(ctx, db); nested != tx {
				t.Fatal("same-pool nested transaction did not reuse the outer transaction")
			}
			AfterCommit(ctx, db, func() { called = append(called, "nested") })
			if !slices.Equal(called, []string{"immediate"}) {
				t.Fatalf("commit callbacks ran early: %v", called)
			}
			return nil
		})
	})
	if err != nil || !slices.Equal(called, []string{"immediate", "outer", "nested"}) {
		t.Fatalf("callbacks=%v err=%v", called, err)
	}
}

func TestWithTxDiscardsCallbacksAfterRollbackOrCommitError(t *testing.T) {
	failure := errors.New("transaction failure")
	for _, rollback := range []bool{false, true} {
		db, mock := mockPool(t)
		mock.ExpectBegin()
		if rollback {
			mock.ExpectRollback()
		} else {
			mock.ExpectCommit().WillReturnError(failure)
		}
		err := WithTx(t.Context(), db, func(ctx context.Context) error {
			AfterCommit(ctx, db, func() { t.Error("callback ran without a successful commit") })
			if rollback {
				return failure
			}
			return nil
		})
		if !errors.Is(err, failure) {
			t.Fatalf("rollback=%v err=%v", rollback, err)
		}
	}
}
