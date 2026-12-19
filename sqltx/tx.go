// Package sqltx shares transactions between txrelay and business repositories.
package sqltx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/jmoiron/sqlx"
)

// ErrTransactionRequired indicates that a store needs a transaction on its pool.
var ErrTransactionRequired = errors.New("txrelay: transaction for this database is required")

type txKey struct{ db *sqlx.DB }

type phase uint8

const (
	active phase = iota
	committing
	committed
	aborted
)

type transaction struct {
	tx          *sqlx.Tx
	mu          sync.Mutex
	nested      int
	failure     error
	phase       phase
	afterCommit []func()
}

// TxFromContext resolves a transaction belonging to this exact pool.
// An expired context retains the finished transaction so writes fail with
// sql.ErrTxDone instead of silently falling back to autocommit.
func TxFromContext(ctx context.Context, db *sqlx.DB) (*sqlx.Tx, bool) {
	state, ok := ctx.Value(txKey{db}).(*transaction)
	if !ok {
		return nil, false
	}
	return state.tx, true
}

// Executor uses the caller's transaction if present, or the pool otherwise.
func Executor(ctx context.Context, db *sqlx.DB) sqlx.ExtContext {
	if tx, ok := TxFromContext(ctx, db); ok {
		return tx
	}
	return db
}

// AfterCommit runs a best-effort notification after a successful commit,
// or immediately outside a transaction. A failed notification cannot undo
// the commit or prevent other notifications from running.
func AfterCommit(ctx context.Context, db *sqlx.DB, fn func()) {
	if state, ok := ctx.Value(txKey{db}).(*transaction); ok {
		state.mu.Lock()
		switch state.phase {
		case active, committing:
			state.afterCommit = append(state.afterCommit, fn)
			state.mu.Unlock()
			return
		case aborted:
			state.mu.Unlock()
			return
		}
		state.mu.Unlock()
	}
	notify(fn)
}

func notify(fn func()) {
	defer func() {
		if recover() != nil {
			slog.Error("txrelay: after-commit notification panicked")
		}
	}()
	fn()
}

// WithTx commits fn and reuses an enclosing transaction on the same pool.
// A nested failure makes the shared transaction rollback-only, even when
// the caller catches the error or panic. Join child goroutines before returning.
func WithTx(ctx context.Context, db *sqlx.DB, fn func(context.Context) error) error {
	return WithTxOptions(ctx, db, nil, fn)
}

func (s *transaction) join(ctx context.Context, fn func(context.Context) error) (err error) {
	s.mu.Lock()
	if s.phase != active {
		s.mu.Unlock()
		return sql.ErrTxDone
	}
	s.nested++
	s.mu.Unlock()
	// Leave the panic untouched while preventing a recovering parent from committing.
	returned := false
	defer func() {
		s.mu.Lock()
		s.nested--
		if !returned {
			err = errors.New("txrelay: nested transaction did not return")
		}
		if s.failure == nil {
			s.failure = err
		}
		s.mu.Unlock()
	}()
	if err = ctx.Err(); err == nil {
		err = fn(ctx)
	}
	returned = true
	if err == nil {
		err = ctx.Err()
	}
	return err
}

// WithTxOptions starts a transaction with options when there is no enclosing transaction.
func WithTxOptions(ctx context.Context, db *sqlx.DB, options *sql.TxOptions, fn func(context.Context) error) error {
	if state, ok := ctx.Value(txKey{db}).(*transaction); ok {
		return state.join(ctx, fn)
	}
	tx, err := db.BeginTxx(ctx, options)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	state := &transaction{tx: tx}
	defer func() {
		state.mu.Lock()
		if state.phase != committed {
			state.phase = aborted
		}
		state.afterCommit = nil
		state.mu.Unlock()
		_ = tx.Rollback()
	}()
	err = fn(context.WithValue(ctx, txKey{db}, state))
	state.mu.Lock()
	state.phase = committing
	if err == nil {
		err = state.failure
	}
	if err == nil && state.nested != 0 {
		err = errors.New("txrelay: nested transaction still active")
	}
	state.mu.Unlock()
	if err != nil {
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			return errors.Join(err, fmt.Errorf("rollback transaction: %w", rollbackErr))
		}
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	state.mu.Lock()
	state.phase = committed
	callbacks := state.afterCommit
	state.afterCommit = nil
	state.mu.Unlock()
	for _, fn := range callbacks {
		notify(fn)
	}
	return nil
}
