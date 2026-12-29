// Package postgressql implements txrelay durability on PostgreSQL.
package postgressql

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jmoiron/sqlx"
	"github.com/soyacen/txrelay"
	"github.com/soyacen/txrelay/persistence/internal/queue"
	"github.com/soyacen/txrelay/sqltx"
)

// Schema installs the queues in the selected PostgreSQL schema.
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
	return &Queue{db: s.db, table: "event_consumer_receipts", consumer: pgtype.PreallocBytes(consumer)}, nil
}

// Enqueue appends an event to its ordered stream in the caller's business transaction.
func (s *Store) Enqueue(ctx context.Context, event *cloudevents.Event, key []byte) error {
	tx, ok := sqltx.TxFromContext(ctx, s.db)
	if !ok {
		return sqltx.ErrTransactionRequired
	}
	payload, err := queue.EncodeEvent(event, key)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		WITH stream AS (
			INSERT INTO outbox_streams (partition_key, last_sequence) VALUES ($1, 1)
			ON CONFLICT (partition_key) DO UPDATE SET last_sequence = outbox_streams.last_sequence + 1
			RETURNING id, last_sequence
		)
		INSERT INTO outbox_events (stream_id, stream_sequence, event_source, event_id, payload, available_at, created_at)
		SELECT id, last_sequence, $2, $3, $4::json, clock_timestamp(), clock_timestamp() FROM stream`,
		pgtype.PreallocBytes(key), pgtype.PreallocBytes(event.Source()), pgtype.PreallocBytes(event.ID()), pgtype.PreallocBytes(payload))
	if err != nil {
		return fmt.Errorf("enqueue outbox event: %w", err)
	}
	return nil
}

// Queue is one outbox or consumer-scoped inbox.
type Queue struct {
	db       *sqlx.DB
	table    string
	consumer pgtype.PreallocBytes
}

var (
	_ txrelay.Queue        = (*Queue)(nil)
	_ txrelay.ReceiptStore = (*Queue)(nil)
)

func (q *Queue) inbox() bool { return q.consumer != nil }

func (q *Queue) scope(alias string) (string, []any) {
	if q.inbox() {
		return alias + "consumer_name = ? AND ", []any{q.consumer}
	}
	return "", nil
}

// Receive commits a receipt before the broker record can be acknowledged.
func (q *Queue) Receive(ctx context.Context, receipt txrelay.Receipt) error {
	row, err := queue.PrepareReceipt(q.inbox(), receipt)
	if err != nil {
		return err
	}
	if _, ok := sqltx.TxFromContext(ctx, q.db); ok {
		return errors.New("txrelay postgressql: receive requires an independent commit")
	}
	pos := receipt.Position
	sequence := "$7"
	var allocate string
	if pos.Sequence == nil && row.StreamKey != nil {
		sequence = "(SELECT last_sequence FROM stream)"
		allocate = `WITH stream AS (
			INSERT INTO inbox_streams (consumer_name, protocol, destination, partition_no, stream_key, last_sequence)
			VALUES ($1, $4, $5, $6, $9, 1)
			ON CONFLICT (consumer_name, protocol, destination, partition_no, stream_key)
			DO UPDATE SET last_sequence = inbox_streams.last_sequence + 1
			RETURNING last_sequence
		) `
	}

	// Allocation and receipt insertion commit together in a single statement.
	query := allocate + fmt.Sprintf(`
		INSERT INTO event_consumer_receipts
		  (consumer_name, event_source, event_id, protocol, destination, partition_no, broker_sequence, stream_sequence, partition_key,
		   stream_key, payload, trace_context, status, last_error, created_at, available_at, finished_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, %s, $8, $9, $10::json, $11::json, $12, $13,
		        clock_timestamp(), clock_timestamp(), CASE WHEN $12::smallint = 1 THEN NULL ELSE clock_timestamp() END)
		ON CONFLICT DO NOTHING`, sequence)
	_, err = q.db.ExecContext(ctx, query, q.consumer, encodeIdentity(row.Source), encodeIdentity(row.ID), pgtype.PreallocBytes(pos.Protocol),
		pgtype.PreallocBytes(pos.Destination), pgtype.Int4{Int32: pos.Partition, Valid: true}, numericSequence(pos.Sequence),
		pgtype.PreallocBytes(pos.Key), pgtype.PreallocBytes(row.StreamKey), pgtype.PreallocBytes(row.Payload),
		pgtype.PreallocBytes(row.Trace), smallint(row.Status), nullableText(row.Reason))
	if err != nil {
		return fmt.Errorf("persist inbox receipt: %w", err)
	}
	return nil
}

func encodeIdentity(value *string) pgtype.PreallocBytes {
	if value == nil {
		return nil
	}
	return pgtype.PreallocBytes(*value)
}

func nullableText(value *string) pgtype.Text {
	if value == nil {
		return pgtype.Text{}
	}
	return pgtype.Text{String: *value, Valid: true}
}

func bigint(value int64) pgtype.Int8 { return pgtype.Int8{Int64: value, Valid: true} }
func numericSequence(sequence *uint64) pgtype.Numeric {
	if sequence == nil {
		return pgtype.Numeric{}
	}
	return pgtype.Numeric{Int: new(big.Int).SetUint64(*sequence), Valid: true}
}
func smallint(value int) pgtype.Int2 { return pgtype.Int2{Int16: int16(value), Valid: true} }
func bind(query string) string       { return sqlx.Rebind(sqlx.DOLLAR, query) }
func interval(d time.Duration) pgtype.Interval {
	return pgtype.Interval{Microseconds: d.Microseconds(), Valid: true}
}

type deliveryRow struct {
	ID          pgtype.Int8           `db:"id"`
	Payload     *pgtype.PreallocBytes `db:"payload"`
	Attempts    pgtype.Int8           `db:"attempts"`
	Key         *pgtype.PreallocBytes `db:"partition_key"`
	Protocol    pgtype.PreallocBytes  `db:"protocol"`
	Destination pgtype.PreallocBytes  `db:"destination"`
	Partition   pgtype.Int4           `db:"partition_no"`
	Sequence    pgtype.Numeric        `db:"broker_sequence"`
	Trace       *pgtype.PreallocBytes `db:"trace_context"`
	LastError   pgtype.Text           `db:"last_error"`
}

func bytesOf(value *pgtype.PreallocBytes) []byte {
	if value == nil {
		return nil
	}
	if *value == nil {
		// The pointer distinguishes an empty bytea from SQL NULL.
		return []byte{}
	}
	return *value
}

func (r deliveryRow) position() (txrelay.Position, error) {
	position := txrelay.Position{Key: bytesOf(r.Key), Protocol: string(r.Protocol), Destination: string(r.Destination), Partition: r.Partition.Int32}
	if r.Sequence.Valid {
		value, err := r.Sequence.Value()
		if err != nil {
			return position, fmt.Errorf("encode stored broker sequence: %w", err)
		}
		sequence, err := strconv.ParseUint(value.(string), 10, 64)
		if err != nil {
			return position, fmt.Errorf("decode stored broker sequence: %w", err)
		}
		position.Sequence = &sequence
	}
	if r.Trace != nil {
		if err := json.Unmarshal(*r.Trace, &position.Trace); err != nil {
			return position, fmt.Errorf("decode stored trace context: %w", err)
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
		return nil, errors.New("txrelay postgressql: invalid claim limits")
	}
	if _, ok := sqltx.TxFromContext(ctx, q.db); ok {
		return nil, errors.New("txrelay postgressql: claim requires an independent commit")
	}
	var deliveries []txrelay.Delivery
	err := sqltx.WithTxOptions(ctx, q.db, &sql.TxOptions{Isolation: sql.LevelReadCommitted}, func(ctx context.Context) error {
		tx, _ := sqltx.TxFromContext(ctx, q.db)
		scope, args := q.scope("candidate.")
		query := fmt.Sprintf(`SELECT %s FROM %s AS candidate
			WHERE %scandidate.status = ? AND candidate.attempts < ?
			  AND candidate.available_at <= statement_timestamp()
			  AND NOT EXISTS (SELECT 1 FROM %s AS earlier WHERE %s AND earlier.status IN (1, 2, 4))
			ORDER BY candidate.id LIMIT ? FOR UPDATE OF candidate SKIP LOCKED`,
			q.projection(), q.table, scope, q.table, q.predecessor())
		var rows []deliveryRow
		args = append(args, smallint(queue.Pending), bigint(int64(maxAttempts)), bigint(int64(limit)))
		if err := tx.SelectContext(ctx, &rows, bind(query), args...); err != nil || len(rows) == 0 {
			return err
		}
		prefix := queue.BatchToken()
		ids := make(pgtype.FlatArray[pgtype.Int8], 0, len(rows))
		deliveries = make([]txrelay.Delivery, 0, len(rows))
		for _, row := range rows {
			position, err := row.position()
			if err != nil {
				return err
			}
			delivery, err := queue.DecodeDelivery(uint64(row.ID.Int64), int(row.Attempts.Int64)+1, position, bytesOf(row.Payload), prefix)
			if err != nil {
				return err
			}
			ids = append(ids, row.ID)
			deliveries = append(deliveries, delivery)
		}
		update := fmt.Sprintf(`UPDATE %s SET status = $1, lease_token = $2::text || id::text,
			lease_until = clock_timestamp() + $3::interval, attempts = attempts + 1 WHERE id = ANY($4::bigint[])`, q.table)
		_, err := tx.ExecContext(ctx, update, smallint(queue.Leased), pgtype.Text{String: prefix, Valid: true}, interval(lease), ids)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("claim %s: %w", q.table, err)
	}
	return deliveries, nil
}

func (q *Queue) lockClaim(ctx context.Context, tx *sqlx.Tx, id uint64) error {
	if id > math.MaxInt64 {
		return txrelay.ErrClaimLost
	}
	scope, args := q.scope("")
	query := fmt.Sprintf("SELECT id FROM %s WHERE %sid = ? FOR UPDATE", q.table, scope)
	var locked pgtype.Int8
	err := tx.GetContext(ctx, &locked, bind(query), append(args, bigint(int64(id)))...)
	return queue.ClaimResult(err)
}

func (q *Queue) checkClaim(ctx context.Context, exec sqlx.ExtContext, delivery txrelay.Delivery) error {
	if delivery.ID > math.MaxInt64 {
		return txrelay.ErrClaimLost
	}
	scope, args := q.scope("")
	query := fmt.Sprintf("SELECT id FROM %s WHERE %sid = ? AND status = ? AND lease_token = ? AND lease_until > clock_timestamp()", q.table, scope)
	var id pgtype.Int8
	err := sqlx.GetContext(ctx, exec, &id, bind(query), append(args, claimArgs(delivery)...)...)
	return queue.ClaimResult(err)
}

func claimArgs(delivery txrelay.Delivery) []any {
	return []any{bigint(int64(delivery.ID)), smallint(queue.Leased), pgtype.Text{String: delivery.Token, Valid: true}}
}

func (q *Queue) markDone(ctx context.Context, tx *sqlx.Tx, delivery txrelay.Delivery) error {
	scope, args := q.scope("")
	query := fmt.Sprintf(`UPDATE %s SET status = ?, lease_token = NULL, lease_until = NULL,
		last_error = NULL, finished_at = clock_timestamp()
		WHERE %sid = ? AND status = ? AND lease_token = ? AND lease_until > clock_timestamp()`, q.table, scope)
	params := append([]any{smallint(queue.Done)}, append(args, claimArgs(delivery)...)...)
	return queue.RequireAffected(tx.ExecContext(ctx, bind(query), params...))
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
		query := fmt.Sprintf(`UPDATE %s SET status = ?, available_at = clock_timestamp() + ?::interval,
			lease_until = NULL, lease_token = NULL, last_error = 'attempt_failed',
			finished_at = CASE WHEN ?::boolean THEN clock_timestamp() END
			WHERE %sid = ? AND status = ? AND lease_token = ? AND lease_until > clock_timestamp()`, q.table, scope)
		params := append([]any{smallint(status), interval(retry), pgtype.Bool{Bool: exhausted, Valid: true}}, append(args, claimArgs(delivery)...)...)
		return queue.RequireAffected(tx.ExecContext(ctx, bind(query), params...))
	})
}
