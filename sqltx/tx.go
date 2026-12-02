// Package sqltx shares transactions between txrelay and business repositories.
package sqltx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/jmoiron/sqlx"
)

// ErrTransactionRequired indicates that a store needs a transaction on its pool.
var ErrTransactionRequired = errors.New("txrelay: transaction for this database is required")

type txKey struct{ db *sqlx.DB }

type transaction struct {
	tx          *sqlx.Tx
	afterCommit []func()
}

// TxFromContext resolves a transaction belonging to this exact pool.
func TxFromContext(ctx context.Context, db *sqlx.DB) (*sqlx.Tx, bool) {
	state, ok := ctx.Value(txKey{db}).(*transaction)
	if !ok {
		return nil, false
	}
	return state.tx, true
}

// AfterCommit runs fn after a successful commit, or immediately outside a transaction.
func AfterCommit(ctx context.Context, db *sqlx.DB, fn func()) {
	if state, ok := ctx.Value(txKey{db}).(*transaction); ok {
		state.afterCommit = append(state.afterCommit, fn)
		return
	}
	fn()
}

// WithTx commits fn and reuses an enclosing transaction on the same pool.
func WithTx(ctx context.Context, db *sqlx.DB, fn func(context.Context) error) error {
	return WithTxOptions(ctx, db, nil, fn)
}

// WithTxOptions starts a transaction with options when there is no enclosing transaction.
func WithTxOptions(ctx context.Context, db *sqlx.DB, options *sql.TxOptions, fn func(context.Context) error) error {
	if _, ok := TxFromContext(ctx, db); ok {
		return fn(ctx)
	}
	tx, err := db.BeginTxx(ctx, options)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback()
	state := &transaction{tx: tx}
	if err := fn(context.WithValue(ctx, txKey{db}, state)); err != nil {
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			return errors.Join(err, fmt.Errorf("rollback transaction: %w", rollbackErr))
		}
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	for _, fn := range state.afterCommit {
		fn()
	}
	return nil
}
