// Package mysql implements txrelay durability on MySQL 8 InnoDB.
package mysql

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/jmoiron/sqlx"
	"github.com/soyacen/gox/databasex/mysqlx"
	"github.com/soyacen/txrelay"
	"github.com/soyacen/txrelay/persistence/internal/queue"
	"github.com/soyacen/txrelay/sqltx"
)

// Schema installs the queues in the selected database. Apply it through your migration tool.
//
//go:embed schema.sql
var Schema string

type Store struct{ db *sqlx.DB }

func NewStore(db *sqlx.DB) *Store { return &Store{db: db} }

func (s *Store) Outbox() *Queue { return &Queue{db: s.db, table: "outbox_events"} }

func (s *Store) Inbox(consumer string) (*Queue, error) {
	if err := queue.ValidateConsumer(consumer); err != nil {
		return nil, err
	}
	return &Queue{db: s.db, table: "event_consumer_receipts", consumer: consumer}, nil
}

// Enqueue appends a CloudEvent to the ordered stream for key inside the business transaction.
func (s *Store) Enqueue(ctx context.Context, event *cloudevents.Event, key []byte) error {
	tx, ok := sqltx.TxFromContext(ctx, s.db)
	if !ok {
		return sqltx.ErrTransactionRequired
	}
	payload, err := queue.EncodeEvent(event, key)
	if err != nil {
		return err
	}
	// The update holds the per-key lock through commit and allocates a position
	// visible atomically with the event and the producer's business writes.
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO outbox_streams (partition_key, last_sequence) VALUES (?, 1)
		ON DUPLICATE KEY UPDATE last_sequence = last_sequence + 1`, key); err != nil {
		return fmt.Errorf("allocate outbox position: %w", err)
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO outbox_events (stream_id, stream_sequence, event_source, event_id, payload, available_at, created_at)
		SELECT id, last_sequence, ?, ?, ?, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3)
		FROM outbox_streams WHERE partition_key = ?`, event.Source(), event.ID(), payload, key)
	if err != nil {
		return fmt.Errorf("enqueue outbox event: %w", err)
	}
	return nil
}

// Queue is one outbox or consumer-scoped inbox.
type Queue struct {
	db       *sqlx.DB
	table    string
	consumer string
}

func (q *Queue) inbox() bool { return q.consumer != "" }

func (q *Queue) scope(alias string) (string, []any) {
	if q.inbox() {
		return alias + "consumer_name = ? AND ", []any{q.consumer}
	}
	return "", nil
}

// Receive stores a broker record in its own transaction before the caller may acknowledge it.
func (q *Queue) Receive(ctx context.Context, receipt txrelay.Receipt) error {
	position := receipt.Position
	row, err := queue.PrepareReceipt(q.inbox(), receipt)
	if err != nil {
		return err
	}
	if _, ok := sqltx.TxFromContext(ctx, q.db); ok {
		return errors.New("txrelay mysql: receive requires an independent commit")
	}
	err = sqltx.WithTx(ctx, q.db, func(ctx context.Context) error {
		tx, _ := sqltx.TxFromContext(ctx, q.db)
		sequence := position.Sequence
		if sequence == nil && row.StreamKey != nil {
			args := []any{q.consumer, position.Protocol, position.Destination, position.Partition, row.StreamKey}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO inbox_streams (consumer_name, protocol, destination, partition_no, stream_key, last_sequence)
				VALUES (?, ?, ?, ?, ?, 1)
				ON DUPLICATE KEY UPDATE last_sequence = last_sequence + 1`, args...); err != nil {
				return fmt.Errorf("allocate inbox sequence: %w", err)
			}
			var last mysqlx.BigIntUnsigned
			if err := tx.GetContext(ctx, &last, `
				SELECT last_sequence FROM inbox_streams WHERE consumer_name = ? AND protocol = ?
				AND destination = ? AND partition_no = ? AND stream_key = ?`, args...); err != nil {
				return fmt.Errorf("read allocated inbox sequence: %w", err)
			}
			sequence = &last.Uint64
		}
		_, err := tx.ExecContext(ctx, `
		INSERT INTO event_consumer_receipts
		  (consumer_name, event_source, event_id, protocol, destination, partition_no, broker_sequence, stream_sequence, partition_key,
		   stream_key, payload, trace_context, status, last_error, created_at, available_at, finished_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3), IF(? = 1, NULL, UTC_TIMESTAMP(3)))
		ON DUPLICATE KEY UPDATE id = id`, q.consumer, row.Source, row.ID, position.Protocol, position.Destination, position.Partition,
			position.Sequence, sequence, nullableBytes(position.Key), nullableBytes(row.StreamKey),
			nullableBytes(row.Payload), nullableBytes(row.Trace), row.Status, row.Reason, row.Status)
		return err
	})
	if err != nil {
		return fmt.Errorf("persist inbox receipt: %w", err)
	}
	return nil
}

func nullableBytes(value []byte) any {
	if value == nil {
		return nil
	}
	return value
}

type deliveryRow struct {
	ID          mysqlx.BigIntUnsigned `db:"id"`
	Payload     mysqlx.Blob           `db:"payload"`
	Attempts    mysqlx.IntUnsigned    `db:"attempts"`
	Key         mysqlx.Blob           `db:"partition_key"`
	Protocol    mysqlx.Blob           `db:"protocol"`
	Destination mysqlx.Blob           `db:"destination"`
	Partition   mysqlx.Int            `db:"partition_no"`
	Sequence    mysqlx.BigIntUnsigned `db:"broker_sequence"`
	Trace       mysqlx.JSON           `db:"trace_context"`
	LastError   mysqlx.Text           `db:"last_error"`
}

func (r deliveryRow) position() (txrelay.Position, error) {
	position := txrelay.Position{Key: r.Key.Bytes, Protocol: string(r.Protocol.Bytes), Destination: string(r.Destination.Bytes), Partition: r.Partition.Int32}
	if r.Sequence.Valid {
		position.Sequence = &r.Sequence.Uint64
	}
	if len(r.Trace.Bytes) != 0 {
		if err := json.Unmarshal(r.Trace.Bytes, &position.Trace); err != nil {
			return position, err
		}
	}
	return position, nil
}

func (q *Queue) projection() string {
	if q.inbox() {
		return "candidate.id, payload, attempts, partition_key, protocol, destination, partition_no, broker_sequence, trace_context, last_error"
	}
	return "candidate.id, payload, attempts, (SELECT partition_key FROM outbox_streams WHERE id = candidate.stream_id) AS partition_key, last_error"
}

func (q *Queue) predecessor() string {
	if q.inbox() {
		// A lower broker sequence can arrive after a higher one was leased.
		// Wait for that lease too, even though it is not a predecessor.
		return `earlier.consumer_name = candidate.consumer_name AND earlier.protocol = candidate.protocol
			AND earlier.destination = candidate.destination
			AND earlier.partition_no = candidate.partition_no AND earlier.stream_key = candidate.stream_key
			AND (earlier.stream_sequence < candidate.stream_sequence OR earlier.status = 2)`
	}
	return "earlier.stream_id = candidate.stream_id AND earlier.stream_sequence < candidate.stream_sequence"
}

func (q *Queue) Claim(ctx context.Context, limit int, lease time.Duration, maxAttempts int) ([]txrelay.Delivery, error) {
	if limit < 1 || lease < time.Millisecond || maxAttempts < 1 {
		return nil, errors.New("txrelay mysql: invalid claim limits")
	}
	if _, ok := sqltx.TxFromContext(ctx, q.db); ok {
		return nil, errors.New("txrelay mysql: claim requires an independent commit")
	}
	var deliveries []txrelay.Delivery
	err := sqltx.WithTxOptions(ctx, q.db, &sql.TxOptions{Isolation: sql.LevelReadCommitted}, func(ctx context.Context) error {
		tx, _ := sqltx.TxFromContext(ctx, q.db)
		scope, args := q.scope("candidate.")
		query := fmt.Sprintf(`SELECT %s FROM %s AS candidate
			WHERE %scandidate.status = ? AND candidate.attempts < ?
			  AND candidate.available_at <= UTC_TIMESTAMP(3)
			  AND NOT EXISTS (SELECT 1 FROM %s AS earlier WHERE %s AND earlier.status IN (1, 2, 4))
			ORDER BY candidate.id LIMIT ? FOR UPDATE OF candidate SKIP LOCKED`,
			q.projection(), q.table, scope, q.table, q.predecessor())
		args = append(args, queue.Pending, maxAttempts, limit)
		var rows []deliveryRow
		if err := tx.SelectContext(ctx, &rows, query, args...); err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		prefix := queue.BatchToken()
		ids := make([]uint64, 0, len(rows))
		deliveries = make([]txrelay.Delivery, 0, len(rows))
		for _, row := range rows {
			position, err := row.position()
			if err != nil {
				return err
			}
			delivery, err := queue.DecodeDelivery(row.ID.Uint64, int(row.Attempts.Uint32)+1, position, row.Payload.Bytes, prefix)
			if err != nil {
				return err
			}
			ids = append(ids, delivery.ID)
			deliveries = append(deliveries, delivery)
		}
		update := fmt.Sprintf(`UPDATE %s SET status = ?, lease_token = CONCAT(?, id),
			lease_until = TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(3)), attempts = attempts + 1 WHERE id IN (?)`, q.table)
		update, params, err := sqlx.In(update, queue.Leased, prefix, lease.Microseconds(), ids)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, update, params...)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("claim %s: %w", q.table, err)
	}
	return deliveries, nil
}

func (q *Queue) lockClaim(ctx context.Context, tx *sqlx.Tx, id uint64) error {
	scope, args := q.scope("")
	query := fmt.Sprintf("SELECT id FROM %s WHERE %sid = ? FOR UPDATE", q.table, scope)
	var locked mysqlx.BigIntUnsigned
	return queue.ClaimResult(tx.GetContext(ctx, &locked, query, append(args, id)...))
}

func (q *Queue) checkClaim(ctx context.Context, exec sqlx.ExtContext, delivery txrelay.Delivery) error {
	scope, args := q.scope("")
	query := fmt.Sprintf("SELECT id FROM %s WHERE %sid = ? AND status = ? AND lease_token = ? AND lease_until > UTC_TIMESTAMP(3)", q.table, scope)
	var id mysqlx.BigIntUnsigned
	err := sqlx.GetContext(ctx, exec, &id, query, append(args, delivery.ID, queue.Leased, delivery.Token)...)
	return queue.ClaimResult(err)
}

func (q *Queue) markDone(ctx context.Context, tx *sqlx.Tx, delivery txrelay.Delivery) error {
	scope, args := q.scope("")
	query := fmt.Sprintf(`UPDATE %s SET status = ?, lease_token = NULL, lease_until = NULL,
		last_error = NULL, finished_at = UTC_TIMESTAMP(3)
		WHERE %sid = ? AND status = ? AND lease_token = ? AND lease_until > UTC_TIMESTAMP(3)`, q.table, scope)
	return queue.RequireAffected(tx.ExecContext(ctx, query, append([]any{queue.Done}, append(args, delivery.ID, queue.Leased, delivery.Token)...)...))
}

func (q *Queue) Complete(ctx context.Context, delivery txrelay.Delivery, handle txrelay.HandleFunc) error {
	return queue.Complete(ctx, q.db, q.inbox(), delivery, handle, q.lockClaim, q.checkClaim, q.markDone)
}

func (q *Queue) Fail(ctx context.Context, delivery txrelay.Delivery, retry time.Duration, exhausted bool) error {
	return queue.WithClaimLock(ctx, q.db, delivery.ID, q.lockClaim, func(ctx context.Context, tx *sqlx.Tx) error {
		status := queue.Pending
		if exhausted {
			status = queue.Dead
		}
		scope, args := q.scope("")
		query := fmt.Sprintf(`UPDATE %s SET status = ?, available_at = TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(3)),
			lease_until = NULL, lease_token = NULL, last_error = 'attempt_failed',
			finished_at = IF(? = 4, UTC_TIMESTAMP(3), NULL)
			WHERE %sid = ? AND status = ? AND lease_token = ? AND lease_until > UTC_TIMESTAMP(3)`, q.table, scope)
		params := append([]any{status, retry.Microseconds(), status}, append(args, delivery.ID, queue.Leased, delivery.Token)...)
		return queue.RequireAffected(tx.ExecContext(ctx, query, params...))
	})
}
