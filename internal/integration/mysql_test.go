package integration

import (
	"crypto/rand"
	"os"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	relaymysql "github.com/soyacen/txrelay/persistence/mysql"
)

func mysqlDB(t *testing.T) *sqlx.DB {
	t.Helper()
	dsn := os.Getenv("TXRELAY_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set TXRELAY_TEST_MYSQL_DSN for disposable MySQL integration tests")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DBName = ""
	cfg.ParseTime = true
	admin, err := sqlx.Connect("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	name := "txrelay_test_" + rand.Text()
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP DATABASE " + name); err != nil {
			t.Error(err)
		}
	})
	cfg.DBName = name
	cfg.MultiStatements = true
	db, err := sqlx.Connect("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(relaymysql.Schema); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE effects (id VARCHAR(100) PRIMARY KEY, applied INT NOT NULL) ENGINE=InnoDB`); err != nil {
		t.Fatal(err)
	}
	return db
}

func mysqlFixture(t *testing.T) Fixture {
	db := mysqlDB(t)
	store := relaymysql.NewStore(db)
	return Fixture{
		DB: db, Outbox: store.Outbox(), Enqueue: store.Enqueue,
		Inbox:        func(consumer string) (Queue, error) { return store.Inbox(consumer) },
		RecordEffect: "INSERT INTO effects VALUES (?, 1) ON DUPLICATE KEY UPDATE applied = applied + 1",
	}
}

func TestMySQLQueuesOrderingRecoveryAndRollbacks(t *testing.T) {
	t.Run("delivery", func(t *testing.T) { CheckQueues(t, mysqlFixture(t)) })
	t.Run("concurrent enqueue", func(t *testing.T) { CheckConcurrentEnqueue(t, mysqlFixture(t)) })
	t.Run("lease expires during lock wait", func(t *testing.T) { CheckLockedExpiry(t, mysqlFixture(t)) })
}

func TestMySQLKafkaAcknowledgementGaps(t *testing.T) {
	CheckKafkaAcknowledgementGaps(t, mysqlFixture)
}
