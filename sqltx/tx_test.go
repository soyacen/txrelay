package sqltx

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"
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

func TestConcurrentAfterCommit(t *testing.T) {
	db, mock := mockPool(t)
	mock.ExpectBegin()
	mock.ExpectCommit()
	var calls [64]int
	err := WithTx(t.Context(), db, func(ctx context.Context) error {
		var wg sync.WaitGroup
		for i := range calls {
			wg.Go(func() { AfterCommit(ctx, db, func() { calls[i]++ }) })
		}
		wg.Wait()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, count := range calls {
		if count != 1 {
			t.Fatalf("callback %d ran %d times", i, count)
		}
	}
}

func TestNestedFailurePreventsCommit(t *testing.T) {
	for _, mode := range []string{"error", "panic", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			db, mock := mockPool(t)
			mock.ExpectBegin()
			mock.ExpectRollback()
			failure := errors.New("inner failure")
			err := WithTx(t.Context(), db, func(ctx context.Context) error {
				AfterCommit(ctx, db, func() { t.Error("callback ran after rollback") })
				inner, cancel := context.WithCancel(ctx)
				defer cancel()
				func() {
					defer func() {
						if p := recover(); (mode == "panic") != (p == failure) {
							t.Errorf("panic: %v", p)
						}
					}()
					_ = WithTx(inner, db, func(context.Context) error {
						switch mode {
						case "panic":
							panic(failure)
						case "cancel":
							cancel()
							return nil
						}
						return failure
					})
				}()
				return nil
			})
			if err == nil || mode == "error" && !errors.Is(err, failure) || mode == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatalf("outer transaction: %v", err)
			}
		})
	}
}

func TestCommitCallbackLifecycle(t *testing.T) {
	db, mock := mockPool(t)
	mock.ExpectBegin()
	mock.ExpectCommit()
	var calls int
	err := WithTx(t.Context(), db, func(ctx context.Context) error {
		AfterCommit(ctx, db, func() { panic("notification failed") })
		AfterCommit(ctx, db, func() {
			AfterCommit(ctx, db, func() { calls++ })
			if err := WithTx(ctx, db, func(context.Context) error { t.Error("reused finished transaction"); return nil }); !errors.Is(err, sql.ErrTxDone) {
				t.Errorf("stale context: %v", err)
			}
		})
		return nil
	})
	if err != nil || calls != 1 {
		t.Fatalf("callbacks=%d err=%v", calls, err)
	}
}

func TestActiveNestedTransactionPreventsCommit(t *testing.T) {
	db, mock := mockPool(t)
	mock.ExpectBegin()
	mock.ExpectRollback()
	started, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	err := WithTx(t.Context(), db, func(ctx context.Context) error {
		go func() {
			done <- WithTx(ctx, db, func(ctx context.Context) error {
				close(started)
				<-release
				AfterCommit(ctx, db, func() { t.Error("ran callback after rollback") })
				return nil
			})
		}()
		<-started
		return nil
	})
	close(release)
	<-done
	if err == nil {
		t.Fatal("committed while a nested transaction was active")
	}
}
