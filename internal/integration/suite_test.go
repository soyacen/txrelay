package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/cloudevents/sdk-go/protocol/kafka_sarama/v2"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/jmoiron/sqlx"
	"github.com/soyacen/txrelay"
	kafka "github.com/soyacen/txrelay/protocol/kafka_sarama"
	"github.com/soyacen/txrelay/sqltx"
)

type Queue interface {
	txrelay.Queue
	txrelay.ReceiptStore
	Dead(context.Context, uint64, int) ([]txrelay.DeadLetter, error)
	RetryDead(context.Context, uint64) error
	SkipDead(context.Context, uint64) error
}

type Fixture struct {
	DB           *sqlx.DB
	Outbox       Queue
	Inbox        func(string) (Queue, error)
	Enqueue      func(context.Context, *cloudevents.Event, []byte) error
	RecordEffect string
}

var expired = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

func CloudEvent(source, id string) *cloudevents.Event {
	event := cloudevents.NewEvent()
	event.SetID(id)
	event.SetSource(source)
	event.SetType("order.created.v1")
	return &event
}

func enqueue(t *testing.T, f Fixture, key string, ids ...string) {
	t.Helper()
	if err := sqltx.WithTx(t.Context(), f.DB, func(ctx context.Context) error {
		for _, id := range ids {
			if err := f.Enqueue(ctx, CloudEvent("/orders", id), []byte(key)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func mustClaim(t *testing.T, queue Queue) txrelay.Delivery {
	t.Helper()
	jobs, err := queue.Claim(t.Context(), 5, time.Minute, 5)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("wanted one claim, got %+v, %v", jobs, err)
	}
	return jobs[0]
}

func CheckQueues(t *testing.T, f Fixture) {
	db, outbox := f.DB, f.Outbox
	enqueue(t, f, "key", "first", "second")
	enqueue(t, f, "other", "independent")
	var results [2][]txrelay.Delivery
	var errs [2]error
	var wait sync.WaitGroup
	for i := range results {
		wait.Go(func() { results[i], errs[i] = outbox.Claim(t.Context(), 1, time.Minute, 5) })
	}
	wait.Wait()
	var first, independent txrelay.Delivery
	for i, jobs := range results {
		if errs[i] != nil || len(jobs) != 1 {
			t.Fatalf("claim %d: %+v, %v", i, jobs, errs[i])
		}
		switch jobs[0].Event.ID() {
		case "first":
			first = jobs[0]
		case "independent":
			independent = jobs[0]
		default:
			t.Fatalf("claimed out of order: %s", jobs[0].Event.ID())
		}
	}
	if first.ID == 0 || independent.ID == 0 {
		t.Fatal("one stream was claimed twice")
	}
	if err := outbox.Fail(t.Context(), first, 0, true); err != nil {
		t.Fatal(err)
	}
	succeed := func(context.Context, txrelay.Delivery) error { return nil }
	if err := outbox.Complete(t.Context(), independent, succeed); err != nil {
		t.Fatal(err)
	}
	if jobs, err := outbox.Claim(t.Context(), 5, time.Minute, 5); err != nil || len(jobs) != 0 {
		t.Fatalf("dead stream leaked: %+v, %v", jobs, err)
	}
	if err := outbox.RetryDead(t.Context(), first.ID); err != nil {
		t.Fatal(err)
	}
	retry := mustClaim(t, outbox)
	if retry.ID != first.ID || retry.Attempts != 1 {
		t.Fatalf("retry changed identity or budget: %+v", retry)
	}
	if err := outbox.Complete(t.Context(), first, succeed); !errors.Is(err, txrelay.ErrClaimLost) {
		t.Fatal(err)
	}
	if err := outbox.Complete(t.Context(), retry, succeed); err != nil {
		t.Fatal(err)
	}
	if job := mustClaim(t, outbox); job.Event.ID() != "second" {
		t.Fatalf("unexpected successor %s", job.Event.ID())
	}

	inbox, err := f.Inbox("orders")
	if err != nil {
		t.Fatal(err)
	}
	receive := func(source string, offset uint64, disposition txrelay.Disposition) {
		t.Helper()
		if err := inbox.Receive(t.Context(), txrelay.Receipt{
			Position: txrelay.Position{Protocol: "kafka", Destination: "test", Sequence: &offset, Key: []byte("key")},
			Event:    CloudEvent(source, "same-id"), Disposition: disposition,
		}); err != nil {
			t.Fatal(err)
		}
	}
	receive("/first", 1, txrelay.Accepted)
	receive("/first", 2, txrelay.Accepted)
	receive("/duplicate-position", 1, txrelay.Accepted)
	receive("", 3, txrelay.Invalid)
	receive("/second", 4, txrelay.Accepted)
	original := mustClaim(t, inbox)
	if _, err := db.Exec(db.Rebind("UPDATE event_consumer_receipts SET lease_until = ? WHERE id = ?"), expired, original.ID); err != nil {
		t.Fatal(err)
	}
	if n, err := inbox.Recover(t.Context(), 5, 5); err != nil || n != 1 {
		t.Fatalf("recover inbox: %d, %v", n, err)
	}
	job := mustClaim(t, inbox)
	if job.ID != original.ID || job.Attempts != 2 {
		t.Fatalf("recovered receipt changed identity: %+v", job)
	}
	failure := errors.New("fail business write after outbox append")
	err = inbox.Complete(t.Context(), job, func(ctx context.Context, _ txrelay.Delivery) error {
		tx, _ := sqltx.TxFromContext(ctx, db)
		if _, err := tx.ExecContext(ctx, "INSERT INTO effects VALUES ('rollback', 1)"); err != nil {
			return err
		}
		if err := f.Enqueue(ctx, CloudEvent("/consumer", "rollback"), []byte("another")); err != nil {
			return err
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
	var count int
	if err := db.Get(&count, "SELECT COUNT(*) FROM effects"); err != nil || count != 0 {
		t.Fatalf("business rollback: %d, %v", count, err)
	}
	if err := db.Get(&count, "SELECT COUNT(*) FROM outbox_events WHERE event_id = 'rollback'"); err != nil || count != 0 {
		t.Fatalf("outbox rollback: %d, %v", count, err)
	}
	if err := inbox.Complete(t.Context(), job, func(ctx context.Context, _ txrelay.Delivery) error {
		tx, _ := sqltx.TxFromContext(ctx, db)
		if _, err := tx.ExecContext(ctx, "INSERT INTO effects VALUES ('committed', 1)"); err != nil {
			return err
		}
		return f.Enqueue(ctx, CloudEvent("/consumer", "committed"), []byte("another"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Get(&count, "SELECT COUNT(*) FROM effects WHERE id = 'committed'"); err != nil || count != 1 {
		t.Fatalf("business commit: %d, %v", count, err)
	}
	if err := db.Get(&count, "SELECT COUNT(*) FROM outbox_events WHERE event_id = 'committed'"); err != nil || count != 1 {
		t.Fatalf("outbox commit: %d, %v", count, err)
	}
	if err := inbox.Complete(t.Context(), job, succeed); !errors.Is(err, txrelay.ErrClaimLost) {
		t.Fatalf("receipt completed twice: %v", err)
	}
	if jobs, err := inbox.Claim(t.Context(), 5, time.Minute, 5); err != nil || len(jobs) != 0 {
		t.Fatalf("invalid head leaked: %+v, %v", jobs, err)
	}
	letters, err := inbox.Dead(t.Context(), 0, 10)
	if err != nil || len(letters) != 1 || letters[0].Replayable || letters[0].Position.Sequence == nil || *letters[0].Position.Sequence != 3 {
		t.Fatalf("invalid record diagnostics: %+v, %v", letters, err)
	}
	if err := inbox.SkipDead(t.Context(), letters[0].ID); err != nil {
		t.Fatal(err)
	}
	next := mustClaim(t, inbox)
	if next.Event.Source() != "/second" || next.Position.Sequence == nil || *next.Position.Sequence != 4 {
		t.Fatalf("distinct source was lost: %+v", next)
	}
}

type persistedHandler struct {
	db    *sqlx.DB
	query string
}

func (persistedHandler) EventTypes() []string { return []string{"order.created.v1"} }
func (h persistedHandler) Handle(ctx context.Context, event *cloudevents.Event) error {
	tx, ok := sqltx.TxFromContext(ctx, h.db)
	if !ok {
		return errors.New("handler transaction missing")
	}
	_, err := tx.ExecContext(ctx, h.query, event.ID())
	return err
}

func CheckKafkaAcknowledgementGaps(t *testing.T, setup func(*testing.T) Fixture) {
	brokers := os.Getenv("TXRELAY_TEST_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("set TXRELAY_TEST_KAFKA_BROKERS for disposable Kafka integration tests")
	}
	f := setup(t)
	db, outbox := f.DB, f.Outbox
	topic := "txrelay_test_" + rand.Text()
	settings := kafka.Config{Brokers: strings.Split(brokers, ","), ClientID: topic}
	saramaConfig, err := kafka.NewConfig(settings.ClientID, settings)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := sarama.NewClusterAdmin(settings.Brokers, saramaConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if err := admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false); err != nil {
		t.Fatal(err)
	}
	defer admin.DeleteTopic(topic)
	producer, err := kafka.NewProducer(settings)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	inbox, err := f.Inbox(topic)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := txrelay.NewRegistry(persistedHandler{db: db, query: f.RecordEffect})
	if err != nil {
		t.Fatal(err)
	}
	receiver := txrelay.Receiver{Store: inbox, Handlers: registry}

	enqueue(t, f, "key", "once", "barrier")
	first := mustClaim(t, outbox)
	first.Event.DataEncoded = []byte{0xff, 0, 1}
	acked := errors.New("lost process after producer acknowledgement")
	err = outbox.Complete(t.Context(), first, func(ctx context.Context, delivery txrelay.Delivery) error {
		if err := producer.Topic(topic)(ctx, delivery); err != nil {
			return err
		}
		return acked
	})
	if !errors.Is(err, acked) {
		t.Fatal(err)
	}

	// Read the broker record and persist it without acknowledging an offset.
	consumer, err := sarama.NewConsumer(settings.Brokers, saramaConfig)
	if err != nil {
		t.Fatal(err)
	}
	partition, err := consumer.ConsumePartition(topic, 0, sarama.OffsetOldest)
	if err != nil {
		_ = consumer.Close()
		t.Fatal(err)
	}
	func() {
		defer consumer.Close()
		defer partition.Close()
		select {
		case message := <-partition.Messages():
			event, err := binding.ToEvent(t.Context(), kafka_sarama.NewMessageFromConsumerMessage(message))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(event.Data(), []byte{0xff, 0, 1}) {
				t.Fatalf("producer changed binary event data: %x", event.Data())
			}
			data, err := json.Marshal(event)
			if err != nil || len(data) == 0 {
				t.Fatalf("decode broker envelope: %s, %v", data, err)
			}
			if err := receiver.Receive(t.Context(), txrelay.Position{Protocol: "kafka", Destination: topic, Sequence: new(uint64(message.Offset)), Key: message.Key}, event); err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("broker did not return the first event")
		}
	}()

	worker, err := txrelay.NewWorker(inbox, registry.Handle, txrelay.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := worker.Drain(t.Context()); err != nil || n != 1 {
		t.Fatalf("execute stored receipt before redelivery: %d, %v", n, err)
	}
	if _, err := db.Exec(db.Rebind("UPDATE outbox_events SET lease_until = ? WHERE id = ?"), expired, first.ID); err != nil {
		t.Fatal(err)
	}
	if n, err := outbox.Recover(t.Context(), 5, 5); err != nil || n != 1 {
		t.Fatalf("recover outbox: %d, %v", n, err)
	}
	for _, id := range []string{"once", "barrier"} {
		delivery := mustClaim(t, outbox)
		if delivery.Event.ID() != id {
			t.Fatalf("got %s, want %s", delivery.Event.ID(), id)
		}
		if id == "once" {
			delivery.Event.DataEncoded = first.Event.DataEncoded
		}
		attempt, cancel := context.WithCancelCause(t.Context())
		err := outbox.Complete(attempt, delivery, func(ctx context.Context, delivery txrelay.Delivery) error {
			err := producer.Topic(topic)(ctx, delivery)
			cancel(context.DeadlineExceeded)
			return err
		})
		cancel(nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	group, err := kafka.NewGroup(settings, kafka.GroupConfig{GroupID: topic, Topics: []string{topic}}, receiver, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- group.Run(ctx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
		_ = group.Close()
	}()

	deadline := time.Now().Add(15 * time.Second)
	for {
		stats, err := inbox.Stats(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if stats.Pending == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiting for unique barrier receipt: %+v", stats)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if n, err := worker.Drain(t.Context()); err != nil || n != 1 {
		t.Fatalf("execute barrier only: %d, %v", n, err)
	}
	var applied, count int
	if err := db.Get(&applied, "SELECT SUM(applied) FROM effects"); err != nil || applied != 2 {
		t.Fatalf("duplicate business application: %d, %v", applied, err)
	}
	if err := db.Get(&count, "SELECT COUNT(*) FROM event_consumer_receipts"); err != nil || count != 2 {
		t.Fatalf("duplicate receipt: %d, %v", count, err)
	}
}

// CheckConcurrentEnqueue verifies sequence assignment while another producer
// holds the stream row in a business transaction.
func CheckConcurrentEnqueue(t *testing.T, f Fixture) {
	t.Helper()
	firstReady := make(chan error, 1)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- sqltx.WithTx(t.Context(), f.DB, func(ctx context.Context) error {
			if err := f.Enqueue(ctx, CloudEvent("/producer", "first"), []byte("key")); err != nil {
				firstReady <- err
				return err
			}
			firstReady <- nil
			<-release
			return nil
		})
	}()
	select {
	case err := <-firstReady:
		if err != nil {
			t.Fatal(err)
		}
	case err := <-firstDone:
		t.Fatalf("first producer finished early: %v", err)
	}

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- sqltx.WithTx(t.Context(), f.DB, func(ctx context.Context) error {
			return f.Enqueue(ctx, CloudEvent("/producer", "second"), []byte("key"))
		})
	}()
	select {
	case err := <-secondDone:
		t.Fatalf("second enqueue returned while stream was locked: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	jobs, err := f.Outbox.Claim(t.Context(), 1, time.Minute, 3)
	if err != nil || len(jobs) != 0 {
		t.Fatalf("claim before either business transaction commits: %v, %v", jobs, err)
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	if err := <-secondDone; err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"first", "second"} {
		job := mustClaim(t, f.Outbox)
		if job.Event.ID() != want {
			t.Fatalf("got %s, want %s", job.Event.ID(), want)
		}
		if err := f.Outbox.Complete(t.Context(), job, func(context.Context, txrelay.Delivery) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
}

// CheckLockedExpiry verifies that failure uses the database clock after waiting
// for a row lock, even if the locker did not change the original lease.
func CheckLockedExpiry(t *testing.T, f Fixture) {
	t.Helper()
	enqueue(t, f, "key", "waiting")
	const lease = 500 * time.Millisecond
	jobs, err := f.Outbox.Claim(t.Context(), 1, lease, 2)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("claim: %v, %v", jobs, err)
	}
	lock, err := f.DB.BeginTxx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err := lock.ExecContext(t.Context(), f.DB.Rebind("SELECT id FROM outbox_events WHERE id = ? FOR UPDATE"), jobs[0].ID); err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)
	go func() { result <- f.Outbox.Fail(t.Context(), jobs[0], 0, true) }()
	select {
	case err := <-result:
		t.Fatalf("failure returned while queue row was locked: %v", err)
	case <-time.After(lease):
	}
	if err := lock.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, txrelay.ErrClaimLost) {
		t.Fatalf("failure accepted an expired lease: %v", err)
	}
}
