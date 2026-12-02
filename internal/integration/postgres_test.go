package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"
	"github.com/soyacen/txrelay"
	"github.com/soyacen/txrelay/persistence/postgressql"
)

func postgresDB(t *testing.T) *sqlx.DB {
	t.Helper()
	dsn := os.Getenv("TXRELAY_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set TXRELAY_TEST_POSTGRES_DSN for disposable PostgreSQL integration tests")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin := sqlx.NewDb(stdlib.OpenDB(*config), "pgx")
	t.Cleanup(func() { _ = admin.Close() })
	schema := pgx.Identifier{"txrelay_test_" + rand.Text()}.Sanitize()
	if _, err := admin.ExecContext(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	config.RuntimeParams["search_path"] = schema
	db := sqlx.NewDb(stdlib.OpenDB(*config), "pgx")
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.ExecContext(t.Context(), postgressql.Schema); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), "CREATE TABLE effects (id varchar(100) PRIMARY KEY, applied integer NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	return db
}

func postgresFixture(t *testing.T) Fixture {
	db := postgresDB(t)
	store := postgressql.NewStore(db)
	return Fixture{
		DB: db, Outbox: store.Outbox(), Enqueue: store.Enqueue,
		Inbox:        func(consumer string) (Queue, error) { return store.Inbox(consumer) },
		RecordEffect: "INSERT INTO effects VALUES ($1, 1) ON CONFLICT (id) DO UPDATE SET applied = effects.applied + 1",
	}
}

func TestPostgreSQLQueuesOrderingRecoveryAndRollbacks(t *testing.T) {
	t.Run("delivery", func(t *testing.T) { CheckQueues(t, postgresFixture(t)) })
	t.Run("concurrent enqueue", func(t *testing.T) { CheckConcurrentEnqueue(t, postgresFixture(t)) })
	t.Run("lease expires during lock wait", func(t *testing.T) { CheckLockedExpiry(t, postgresFixture(t)) })
}

func TestPostgreSQLKafkaAcknowledgementGaps(t *testing.T) {
	CheckKafkaAcknowledgementGaps(t, postgresFixture)
}

func TestPostgreSQLPGTypeRoundTrip(t *testing.T) {
	db := postgresDB(t)
	const rawJSON = `{"s":"\u0000","n":1e99999, "a": true}`

	// Exercise the actual stdlib/sqlx scan path and the same fields used by the adapter.
	var result struct {
		Absent  *pgtype.PreallocBytes `db:"absent"`
		Empty   *pgtype.PreallocBytes `db:"empty"`
		Binary  *pgtype.PreallocBytes `db:"binary"`
		Payload *pgtype.PreallocBytes `db:"payload"`
	}
	binary := []byte{0x00, 0xff, 0x5c}
	if err := db.GetContext(t.Context(), &result, `SELECT NULL::bytea AS absent,
		$1::bytea AS empty, $2::bytea AS binary, $3::json AS payload`,
		pgtype.PreallocBytes{}, pgtype.PreallocBytes(binary), pgtype.PreallocBytes(rawJSON)); err != nil {
		t.Fatal(err)
	}
	if result.Absent != nil || result.Empty == nil || len(*result.Empty) != 0 ||
		result.Binary == nil || !bytes.Equal(*result.Binary, binary) ||
		result.Payload == nil || string(*result.Payload) != rawJSON {
		t.Fatalf("unexpected mapped values: %+v", result)
	}

	inbox, err := postgressql.NewStore(db).Inbox("round-trip")
	if err != nil {
		t.Fatal(err)
	}
	sequences := []uint64{0, 10, 1 << 63, ^uint64(0)}
	keys := [][]byte{nil, {}, binary, []byte("fourth")}
	for i, key := range keys {
		event := CloudEvent("/orders", string(rune('a'+i)))
		err := inbox.Receive(t.Context(), txrelay.Receipt{
			Event: event,
			Position: txrelay.Position{Protocol: "nats_jetstream", Destination: "orders", Partition: 2, Sequence: &sequences[i],
				Key: key, Trace: map[string]string{"traceparent": "example"}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	deliveries, err := inbox.Claim(t.Context(), len(keys), time.Minute, 5)
	if err != nil || len(deliveries) != len(keys) {
		t.Fatalf("claim %d records: %v", len(deliveries), err)
	}
	for i, delivery := range deliveries {
		pos := delivery.Position
		if (pos.Key == nil) != (keys[i] == nil) || !bytes.Equal(pos.Key, keys[i]) ||
			pos.Sequence == nil || *pos.Sequence != sequences[i] || pos.Partition != 2 || pos.Trace["traceparent"] != "example" {
			t.Fatalf("record %d had unexpected position: %#v", i, pos)
		}
	}
}
