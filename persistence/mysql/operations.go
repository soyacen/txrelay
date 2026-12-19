package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/jmoiron/sqlx"
	"github.com/soyacen/gox/databasex/mysqlx"
	"github.com/soyacen/txrelay"
	"github.com/soyacen/txrelay/persistence/internal/queue"
	"github.com/soyacen/txrelay/sqltx"
)

func (q *Queue) Recover(ctx context.Context, limit, maxAttempts int) (int64, error) {
	if limit < 1 || maxAttempts < 1 {
		return 0, errors.New("txrelay mysql: invalid recovery limits")
	}
	if _, ok := sqltx.TxFromContext(ctx, q.db); ok {
		return 0, errors.New("txrelay mysql: recovery requires an independent transaction")
	}
	var recovered int64
	err := sqltx.WithTxOptions(ctx, q.db, &sql.TxOptions{Isolation: sql.LevelReadCommitted}, func(ctx context.Context) error {
		tx, _ := sqltx.TxFromContext(ctx, q.db)
		scope, args := q.scope("")
		query := fmt.Sprintf(`SELECT id FROM %s WHERE %s((status = ? AND lease_until <= UTC_TIMESTAMP(3))
			OR (status = ? AND attempts >= ?)) ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED`, q.table, scope)
		var ids []uint64
		if err := tx.SelectContext(ctx, &ids, query, append(args, queue.Leased, queue.Pending, maxAttempts, limit)...); err != nil || len(ids) == 0 {
			return err
		}
		update := fmt.Sprintf(`UPDATE %s SET status = IF(attempts >= ?, ?, ?),
			finished_at = IF(attempts >= ?, UTC_TIMESTAMP(3), NULL), available_at = UTC_TIMESTAMP(3),
			lease_until = NULL, lease_token = NULL, last_error = 'abandoned_or_exhausted' WHERE id IN (?)`, q.table)
		update, params, err := sqlx.In(update, maxAttempts, queue.Dead, queue.Pending, maxAttempts, ids)
		if err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, update, params...)
		if err != nil {
			return err
		}
		recovered, err = result.RowsAffected()
		return err
	})
	if err != nil {
		return 0, err
	}
	return recovered, nil
}

type statsRow struct {
	Pending mysqlx.BigIntUnsigned `db:"pending"`
	Leased  mysqlx.BigIntUnsigned `db:"leased"`
	Dead    mysqlx.BigIntUnsigned `db:"dead"`
	Oldest  mysqlx.DateTime       `db:"oldest"`
}

func (q *Queue) Stats(ctx context.Context) (txrelay.Stats, error) {
	scope, args := q.scope("")
	query := fmt.Sprintf(`SELECT COALESCE(SUM(status = 1), 0) AS pending,
		COALESCE(SUM(status = 2), 0) AS leased, COALESCE(SUM(status = 4), 0) AS dead,
		MIN(CASE WHEN status IN (1, 2, 4) THEN created_at END) AS oldest
		FROM %s WHERE %sstatus IN (1, 2, 4)`, q.table, scope)
	var row statsRow
	err := sqlx.GetContext(ctx, sqltx.Executor(ctx, q.db), &row, query, args...)
	return txrelay.Stats{Pending: row.Pending.Uint64, Leased: row.Leased.Uint64, Dead: row.Dead.Uint64, Oldest: row.Oldest.Time.UTC()}, err
}

// Dead lists dead letters in local row order. after is the last row ID from the preceding page.
func (q *Queue) Dead(ctx context.Context, after uint64, limit int) ([]txrelay.DeadLetter, error) {
	if limit < 1 {
		return nil, errors.New("txrelay mysql: dead-letter page limit must be positive")
	}
	scope, args := q.scope("candidate.")
	query := fmt.Sprintf(`SELECT %s FROM %s AS candidate WHERE %sstatus = ? AND candidate.id > ?
		ORDER BY candidate.id LIMIT ?`, q.projection(), q.table, scope)
	var rows []deliveryRow
	if err := sqlx.SelectContext(ctx, sqltx.Executor(ctx, q.db), &rows, query, append(args, queue.Dead, after, limit)...); err != nil {
		return nil, err
	}
	letters := make([]txrelay.DeadLetter, 0, len(rows))
	for _, row := range rows {
		position, err := row.position()
		if err != nil {
			return nil, err
		}
		letter, err := queue.DecodeDeadLetter(row.ID.Uint64, int(row.Attempts.Uint32), position, row.Payload.Bytes, row.LastError.String)
		if err != nil {
			return nil, err
		}
		letters = append(letters, letter)
	}
	return letters, nil
}

func (q *Queue) RetryDead(ctx context.Context, id uint64) error {
	scope, args := q.scope("")
	query := fmt.Sprintf(`UPDATE %s SET status = ?, attempts = 0, last_error = NULL,
		available_at = UTC_TIMESTAMP(3), finished_at = NULL WHERE %sid = ? AND status = ? AND payload IS NOT NULL`, q.table, scope)
	return queue.DeadResult(sqltx.Executor(ctx, q.db).ExecContext(ctx, query, append([]any{queue.Pending}, append(args, id, queue.Dead)...)...))
}

func (q *Queue) SkipDead(ctx context.Context, id uint64) error {
	scope, args := q.scope("")
	query := fmt.Sprintf(`UPDATE %s SET status = ?, last_error = 'operator_skipped',
		finished_at = UTC_TIMESTAMP(3) WHERE %sid = ? AND status = ?`, q.table, scope)
	return queue.DeadResult(sqltx.Executor(ctx, q.db).ExecContext(ctx, query, append([]any{queue.Skipped}, append(args, id, queue.Dead)...)...))
}
