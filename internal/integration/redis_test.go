package integration

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/soyacen/txrelay"
	relayredis "github.com/soyacen/txrelay/protocol/redis_stream"
)

func TestRedisStreamsAcknowledgementGaps(t *testing.T) {
	endpoint := os.Getenv("TXRELAY_TEST_REDIS_URL")
	if endpoint == "" {
		t.Skip("set TXRELAY_TEST_REDIS_URL for disposable Redis integration tests")
	}
	options, err := redis.ParseURL(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	options.ContextTimeoutEnabled = true
	client := redis.NewClient(options)
	t.Cleanup(func() { _ = client.Close() })
	for _, db := range []struct {
		name  string
		setup func(*testing.T) Fixture
	}{{"MySQL", mysqlFixture}, {"PostgreSQL", postgresFixture}} {
		t.Run(db.name, func(t *testing.T) {
			f := db.setup(t)
			stream, group := "txrelay-test-"+rand.Text(), "orders"
			wrongType := stream + "-wrong-type"
			if err := client.Set(t.Context(), wrongType, "not a stream", 0).Err(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := client.Del(context.WithoutCancel(t.Context()), stream, wrongType).Err(); err != nil {
					t.Error(err)
				}
			})
			producer, err := relayredis.NewProducer(client, stream)
			if err != nil {
				t.Fatal(err)
			}
			rejected, err := relayredis.NewProducer(client, wrongType)
			if err != nil {
				t.Fatal(err)
			}
			checkBrokerAcknowledgementGaps(t, f, brokerPipeline{
				publish: producer.Outbox(), reject: rejected.Outbox(),
				start: func(receiver txrelay.Receiver) (func(context.Context) error, error) {
					consumer, err := relayredis.NewConsumer(client, relayredis.ConsumerConfig{
						Stream: stream, Group: group, Consumer: rand.Text(), ClaimIdle: 2 * time.Second, MessageTimeout: time.Second,
					}, receiver)
					if err != nil {
						return nil, err
					}
					return consumer.Run, nil
				},
				invalid: func(ctx context.Context) error {
					return client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{
						"content-type": "application/cloudevents+json", "data": "invalid JSON",
					}}).Err()
				},
			})
			t.Run("Inbox commit order", func(t *testing.T) { checkRedisInboxCommitOrder(t, f, client) })
		})
	}
}

func checkRedisInboxCommitOrder(t *testing.T, f Fixture, client *redis.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	stream, group := "txrelay-test-"+rand.Text(), "orders"
	if err := client.XGroupCreateMkStream(ctx, stream, group, "0-0").Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Del(context.WithoutCancel(t.Context()), stream).Err(); err != nil {
			t.Error(err)
		}
	})
	producer, err := relayredis.NewProducer(client, stream)
	if err != nil {
		t.Fatal(err)
	}
	key := []byte("same order")
	if err := producer.Send(ctx, key, CloudEvent("/orders", "earlier")); err != nil {
		t.Fatal(err)
	}
	entries, err := client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: group, Consumer: "abandoned", Streams: []string{stream, ">"}, Count: 1, Block: -1,
	}).Result()
	if err != nil || len(entries) != 1 || len(entries[0].Messages) != 1 {
		t.Fatalf("leave earlier delivery pending: %v, %v", entries, err)
	}
	earlier := entries[0].Messages[0].ID
	if err := producer.Send(ctx, key, CloudEvent("/orders", "later")); err != nil {
		t.Fatal(err)
	}
	inbox, err := f.Inbox("redis-commit-order")
	if err != nil {
		t.Fatal(err)
	}
	registry, err := txrelay.NewRegistry(persistedHandler{db: f.DB, query: f.RecordEffect})
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := relayredis.NewConsumer(client, relayredis.ConsumerConfig{
		Stream: stream, Group: group, Consumer: "live", ClaimIdle: time.Minute,
	}, txrelay.Receiver{Handlers: registry, Store: receiptStore(func(ctx context.Context, receipt txrelay.Receipt) error {
		if err := inbox.Receive(ctx, receipt); err != nil {
			return err
		}
		if receipt.Event != nil && receipt.Event.ID() == "later" {
			// Age the abandoned entry only after the later receipt has committed.
			return client.Do(ctx, "XCLAIM", stream, group, "abandoned", 0, earlier, "IDLE", 120000, "JUSTID").Err()
		}
		return nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(runCtx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for {
		stats, err := inbox.Stats(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if stats.Pending == 2 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("did not persist both Redis deliveries")
		case <-time.After(20 * time.Millisecond):
		}
	}
	for _, want := range []string{"later", "earlier"} {
		delivery := mustClaim(t, inbox)
		if id := delivery.Event.ID(); id != want {
			t.Fatalf("claimed %q, want %q in Inbox commit order", id, want)
		}
		if err := inbox.Complete(ctx, delivery, registry.Handle); err != nil {
			t.Fatal(err)
		}
	}
}
