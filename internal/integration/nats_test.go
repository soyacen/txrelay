package integration

import (
	"context"
	"crypto/rand"
	"os"
	"strings"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/soyacen/txrelay"
	relaynats "github.com/soyacen/txrelay/protocol/nats_jetstream"
)

func TestJetStreamAcknowledgementGaps(t *testing.T) {
	endpoint := os.Getenv("TXRELAY_TEST_NATS_URL")
	if endpoint == "" {
		t.Skip("set TXRELAY_TEST_NATS_URL for disposable JetStream integration tests")
	}
	conn, err := nats.Connect(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	for _, db := range []struct {
		name  string
		setup func(*testing.T) Fixture
	}{{"MySQL", mysqlFixture}, {"PostgreSQL", postgresFixture}} {
		t.Run(db.name, func(t *testing.T) {
			f := db.setup(t)
			id := strings.ToLower(rand.Text())
			streamName, subject := "TXRELAY_"+id, "txrelay."+id+".orders"
			stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
				Name: streamName, Subjects: []string{subject}, Storage: jetstream.FileStorage,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := js.DeleteStream(context.WithoutCancel(t.Context()), streamName); err != nil {
					t.Error(err)
				}
			})
			const durable = "inbox"
			if _, err := stream.CreateConsumer(t.Context(), jetstream.ConsumerConfig{
				Durable: durable, AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: 1, MaxDeliver: -1,
			}); err != nil {
				t.Fatal(err)
			}

			config := relaynats.Config{URL: endpoint}
			producer, err := relaynats.NewProducer(relaynats.ProducerConfig{Config: config, Stream: streamName, Subject: subject})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = producer.Close() })
			wrongStream, err := relaynats.NewProducer(relaynats.ProducerConfig{Config: config, Stream: "WRONG", Subject: subject})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = wrongStream.Close() })
			checkBrokerAcknowledgementGaps(t, f, brokerPipeline{
				publish: producer.Outbox(), reject: wrongStream.Outbox(), ordered: true,
				start: func(receiver txrelay.Receiver) (func(context.Context) error, error) {
					consumer, err := relaynats.NewConsumer(relaynats.ConsumerConfig{
						Config: config, Stream: streamName, Durable: durable,
					}, receiver)
					if err != nil {
						return nil, err
					}
					return consumer.Run, nil
				},
				invalid: func(ctx context.Context) error {
					_, err := js.Publish(ctx, subject, []byte("invalid event"))
					return err
				},
			})
		})
	}
}
