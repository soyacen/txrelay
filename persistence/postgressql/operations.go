package postgressql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jmoiron/sqlx"
	"github.com/soyacen/txrelay"
	"github.com/soyacen/txrelay/persistence/internal/queue"
	"github.com/soyacen/txrelay/sqltx"
)

func (q *Queue) Recover(ctx context.Context, limit, maxAttempts int) (int64, error) {
	if limit < 1 || maxAttempts < 1 {
		return 0, errors.New("txrelay postgressql: invalid recovery limits")
	}
	if _, ok := sqltx.TxFromContext(ctx, q.db); ok {
		return 0, errors.New("txrelay postgressql: recovery requires an independent transaction")
	}
	var count int64
	err := sqltx.WithTxOptions(ctx, q.db, &sql.TxOptions{Isolation: sql.LevelReadCommitted}, func(ctx context.Context) error {
		tx, _ := sqltx.TxFromContext(ctx, q.db)
		scope, args := q.scope("")
		query := fmt.Sprintf(`WITH candidates AS (
			SELECT id FROM %[1]s WHERE %[2]s((status = ? AND lease_until <= statement_timestamp())
				OR (status = ? AND attempts >= ?))
			ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED
		)
		UPDATE %[1]s SET status = CASE WHEN attempts >= ? THEN ?::smallint ELSE ?::smallint END,
			finished_at = CASE WHEN attempts >= ? THEN clock_timestamp() END,
			available_at = clock_timestamp(), lease_token = NULL, lease_until = NULL,
			last_error = 'abandoned_or_exhausted'
		WHERE id IN (SELECT id FROM candidates)`, q.table, scope)
		max := bigint(int64(maxAttempts))
		args = append(args, smallint(queue.Leased), smallint(queue.Pending), max, bigint(int64(limit)),
			max, smallint(queue.Dead), smallint(queue.Pending), max)
		result, err := tx.ExecContext(ctx, bind(query), args...)
		if err != nil {
			return err
		}
		count, err = result.RowsAffected()
		return err
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

type statsRow struct {
	Pending pgtype.Int8        `db:"pending"`
	Leased  pgtype.Int8        `db:"leased"`
	Dead    pgtype.Int8        `db:"dead"`
	Oldest  pgtype.Timestamptz `db:"oldest"`
}

func (q *Queue) Stats(ctx context.Context) (txrelay.Stats, error) {
	scope, args := q.scope("")
	query := fmt.Sprintf(`SELECT COUNT(*) FILTER (WHERE status = 1) AS pending,
		COUNT(*) FILTER (WHERE status = 2) AS leased, COUNT(*) FILTER (WHERE status = 4) AS dead,
		MIN(created_at) AS oldest FROM %s WHERE %sstatus IN (1, 2, 4)`, q.table, scope)
	var row statsRow
	if err := sqlx.GetContext(ctx, sqltx.Executor(ctx, q.db), &row, bind(query), args...); err != nil {
		return txrelay.Stats{}, err
	}
	return txrelay.Stats{Pending: uint64(row.Pending.Int64), Leased: uint64(row.Leased.Int64),
		Dead: uint64(row.Dead.Int64), Oldest: row.Oldest.Time.UTC()}, nil
}

// Dead lists a page of dead letters in local row order.
func (q *Queue) Dead(ctx context.Context, after uint64, limit int) ([]txrelay.DeadLetter, error) {
	if limit < 1 {
		return nil, errors.New("txrelay postgressql: dead-letter page limit must be positive")
	}
	if after >= math.MaxInt64 {
		return []txrelay.DeadLetter{}, nil
	}
	scope, args := q.scope("candidate.")
	query := fmt.Sprintf(`SELECT %s FROM %s AS candidate WHERE %sstatus = ? AND candidate.id > ?
		ORDER BY candidate.id LIMIT ?`, q.projection(), q.table, scope)
	var rows []deliveryRow
	if err := sqlx.SelectContext(ctx, sqltx.Executor(ctx, q.db), &rows, bind(query), append(args, smallint(queue.Dead), bigint(int64(after)), bigint(int64(limit)))...); err != nil {
		return nil, err
	}
	letters := make([]txrelay.DeadLetter, 0, len(rows))
	for _, row := range rows {
		position, err := row.position()
		if err != nil {
			return nil, err
		}
		letter, err := queue.DecodeDeadLetter(uint64(row.ID.Int64), int(row.Attempts.Int64), position, bytesOf(row.Payload), row.LastError.String)
		if err != nil {
			return nil, err
		}
		letters = append(letters, letter)
	}
	return letters, nil
}

func (q *Queue) RetryDead(ctx context.Context, id uint64) error {
	if id > math.MaxInt64 {
		return txrelay.ErrNotDead
	}
	scope, args := q.scope("")
	query := fmt.Sprintf(`UPDATE %s SET status = ?, attempts = 0, last_error = NULL,
		available_at = clock_timestamp(), finished_at = NULL WHERE %sid = ? AND status = ? AND payload IS NOT NULL`, q.table, scope)
	params := append([]any{smallint(queue.Pending)}, append(args, bigint(int64(id)), smallint(queue.Dead))...)
	return queue.DeadResult(sqltx.Executor(ctx, q.db).ExecContext(ctx, bind(query), params...))
}

func (q *Queue) SkipDead(ctx context.Context, id uint64) error {
	if id > math.MaxInt64 {
		return txrelay.ErrNotDead
	}
	scope, args := q.scope("")
	query := fmt.Sprintf(`UPDATE %s SET status = ?, last_error = 'operator_skipped',
		finished_at = clock_timestamp() WHERE %sid = ? AND status = ?`, q.table, scope)
	params := append([]any{smallint(queue.Skipped)}, append(args, bigint(int64(id)), smallint(queue.Dead))...)
	return queue.DeadResult(sqltx.Executor(ctx, q.db).ExecContext(ctx, bind(query), params...))
}
