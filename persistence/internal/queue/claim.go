package queue

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/soyacen/txrelay"
	"github.com/soyacen/txrelay/sqltx"
)

type LockClaim func(context.Context, *sqlx.Tx, uint64) error

// WithClaimLock runs fn after the queue row has been locked. Whoever holds the
// row can then check the current lease without using a pre-lock timestamp.
func WithClaimLock(ctx context.Context, db *sqlx.DB, id uint64, lock LockClaim, fn func(context.Context, *sqlx.Tx) error) error {
	if _, ok := sqltx.TxFromContext(ctx, db); ok {
		return errors.New("txrelay: queue update requires an independent transaction")
	}
	return sqltx.WithTx(ctx, db, func(ctx context.Context) error {
		tx, _ := sqltx.TxFromContext(ctx, db)
		if err := lock(ctx, tx, id); err != nil {
			return err
		}
		return fn(ctx, tx)
	})
}

func Complete(ctx context.Context, db *sqlx.DB, inbox bool, delivery txrelay.Delivery, handle txrelay.HandleFunc,
	lock LockClaim, check func(context.Context, sqlx.ExtContext, txrelay.Delivery) error,
	finish func(context.Context, *sqlx.Tx, txrelay.Delivery) error,
) error {
	if inbox {
		return WithClaimLock(ctx, db, delivery.ID, lock, func(ctx context.Context, tx *sqlx.Tx) error {
			if err := check(ctx, tx, delivery); err != nil {
				return err
			}
			if err := handle(ctx, delivery); err != nil {
				return err
			}
			return finish(ctx, tx, delivery)
		})
	}
	if _, ok := sqltx.TxFromContext(ctx, db); ok {
		return errors.New("txrelay: queue update requires an independent transaction")
	}
	if err := check(ctx, db, delivery); err != nil {
		return err
	}
	if err := handle(ctx, delivery); err != nil {
		return err
	}
	// A successful send can be acknowledged after the worker deadline.
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return WithClaimLock(ackCtx, db, delivery.ID, lock, func(ctx context.Context, tx *sqlx.Tx) error {
		return finish(ctx, tx, delivery)
	})
}

func ClaimResult(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return txrelay.ErrClaimLost
	}
	return err
}

func RequireAffected(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count == 0 {
		return txrelay.ErrClaimLost
	}
	return err
}

func DeadResult(result sql.Result, err error) error {
	err = RequireAffected(result, err)
	if errors.Is(err, txrelay.ErrClaimLost) {
		return txrelay.ErrNotDead
	}
	return err
}
