package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

func TestJetStreamBinaryReceipts(t *testing.T) {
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
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			inbox, err := f.Inbox("orders")
			if err != nil {
				t.Fatal(err)
			}
			registry, err := txrelay.NewRegistry(persistedHandler{})
			if err != nil {
				t.Fatal(err)
			}
			streamName, subject := "TXRELAY_"+rand.Text(), "txrelay."+rand.Text()
			stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
				Name: streamName, Subjects: []string{subject}, Storage: jetstream.MemoryStorage,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := js.DeleteStream(context.WithoutCancel(t.Context()), streamName); err != nil {
					t.Error(err)
				}
			})
			pull, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
				Durable: "inbox", AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: 1,
				MaxDeliver: -1, MaxRequestExpires: time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			ambiguous := []byte(`{"specversion":"1.0","source":"/orders","id":"mixed","type":"order.created.v1","data_base64":"YQ==","data":0}`)
			if _, err := js.Publish(ctx, subject, ambiguous); err != nil {
				t.Fatal(err)
			}
			raw := []byte{0, 0xff, 'a'}
			for _, msg := range []struct {
				id, mediaType, key string
				data               []byte
			}{
				{"bad-json", "application/json", "", []byte("bad JSON")},
				{"bad-key", "application/json", "!", []byte("{}")},
				{"octets", "application/octet-stream", "YQ", raw},
				{"opaque", "", "Yg", raw},
				{"json", "application/json", "Yw", []byte("{}")},
			} {
				headers := nats.Header{
					"ce-specversion": {"1.0"}, "ce-id": {msg.id}, "ce-type": {"order.created.v1"}, "ce-source": {"/orders"},
				}
				if msg.mediaType != "" {
					headers.Set("content-type", msg.mediaType)
				}
				if msg.key != "" {
					headers.Set("Txrelay-Ordering-Key", msg.key)
				}
				if _, err := js.PublishMsg(ctx, &nats.Msg{Subject: subject, Header: headers, Data: msg.data}); err != nil {
					t.Fatal(err)
				}
			}
			var connections atomic.Int32
			config := relaynats.Config{URL: endpoint, Options: []nats.Option{func(*nats.Options) error {
				connections.Add(1)
				return nil
			}}}
			consumer, err := relaynats.NewConsumer(relaynats.ConsumerConfig{
				Config: config, Stream: streamName, Durable: "inbox",
			}, txrelay.Receiver{Handlers: registry, Store: inbox})
			if err != nil {
				t.Fatal(err)
			}
			runCtx, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- consumer.Run(runCtx) }()
			defer func() {
				stop()
				select {
				case err := <-done:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(5 * time.Second):
					t.Error("consumer failed to shut down")
				}
			}()
			for {
				info, err := pull.Info(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if info.AckFloor.Stream == 6 {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("consumer did not acknowledge all six deliveries: %+v", info)
				case <-time.After(25 * time.Millisecond):
				}
			}
			stats, err := inbox.Stats(ctx)
			if err != nil || stats.Pending != 3 || stats.Dead != 3 {
				t.Fatalf("unexpected inbox counts: %+v, %v", stats, err)
			}
			dead, err := inbox.Dead(ctx, 0, 10)
			if err != nil || len(dead) != 3 {
				t.Fatalf("expected three diagnostic receipts: %+v, %v", dead, err)
			}
			for i, letter := range dead {
				if letter.Replayable || letter.Position.Sequence == nil || *letter.Position.Sequence != uint64(i+1) {
					t.Fatalf("unexpected diagnostic receipt: %+v", letter)
				}
			}
			jobs, err := inbox.Claim(ctx, 5, time.Minute, 5)
			if err != nil || len(jobs) != 3 {
				t.Fatalf("expected three accepted events: %+v, %v", jobs, err)
			}
			for _, job := range jobs {
				switch job.Event.ID() {
				case "octets", "opaque":
					if !bytes.Equal(job.Event.Data(), raw) {
						t.Fatalf("binary payload changed: %x", job.Event.Data())
					}
				case "json":
					if string(bytes.TrimSpace(job.Event.Data())) != "{}" {
						t.Fatalf("JSON payload changed: %s", job.Event.Data())
					}
				default:
					t.Fatalf("unexpected accepted event: %s", job.Event.ID())
				}
			}
			// The empty stream must tolerate several bounded pulls without
			// treating their normal expiry as a connection failure.
			time.Sleep(2200 * time.Millisecond)
			if got := connections.Load(); got != 1 {
				t.Fatalf("consumer opened %d connections, want 1", got)
			}
		})
	}
}

func TestJetStreamProducerConcurrentOpenAndReconnect(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	streamName, subject := "TXRELAY_"+rand.Text(), "txrelay."+rand.Text()
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: streamName, Subjects: []string{subject}, Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := js.DeleteStream(context.WithoutCancel(t.Context()), streamName); err != nil {
			t.Error(err)
		}
	})
	var connections atomic.Int32
	connected := make(chan *nats.Conn, 1)
	reconnected := make(chan struct{}, 1)
	p, err := relaynats.NewProducer(relaynats.ProducerConfig{
		Config: relaynats.Config{URL: endpoint, Options: []nats.Option{
			func(*nats.Options) error {
				connections.Add(1)
				return nil
			},
			nats.ConnectHandler(func(conn *nats.Conn) {
				select {
				case connected <- conn:
				default:
				}
			}),
			nats.ReconnectHandler(func(*nats.Conn) {
				select {
				case reconnected <- struct{}{}:
				default:
				}
			}),
		}},
		Stream: streamName, Subject: subject,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	const senders = 24
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range senders {
		wg.Go(func() {
			<-start
			if err := p.Send(ctx, []byte("key"), CloudEvent("/orders", rand.Text())); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	if got := connections.Load(); got != 1 {
		t.Fatalf("concurrent first sends opened %d connections, want 1", got)
	}
	select {
	case nc := <-connected:
		if err := nc.ForceReconnect(); err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-reconnected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := p.Send(ctx, []byte("key"), CloudEvent("/orders", "after-reconnect")); err != nil {
		t.Fatal(err)
	}
	info, err := stream.Info(ctx)
	if err != nil || info.State.Msgs != senders+1 {
		t.Fatalf("unexpected stream state: %+v, %v", info, err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.Send(ctx, nil, CloudEvent("/orders", "closed")); err == nil {
		t.Fatal("send succeeded after Close")
	}
}

func TestJetStreamTCPHandshakeDeadline(t *testing.T) {
	if os.Getenv("TXRELAY_TEST_NATS_URL") == "" {
		t.Skip("set TXRELAY_TEST_NATS_URL to enable network integration tests")
	}
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if err := listener.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	p, err := relaynats.NewProducer(relaynats.ProducerConfig{
		Config: relaynats.Config{
			URL: "nats://" + listener.Addr().String(), MessageTimeout: 300 * time.Millisecond, ConnectTimeout: 5 * time.Second,
		},
		Stream: "ORDERS", Subject: "orders",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	done := make(chan error, 1)
	go func() { done <- p.Send(t.Context(), nil, CloudEvent("/orders", "first")) }()
	socket, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected message deadline, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("send did not return at the message deadline")
	}
	if err := socket.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := socket.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("handshake socket was not closed: %v", err)
	}
}
