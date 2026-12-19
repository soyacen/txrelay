package nats_jetstream

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/nats-io/nats.go"
	"github.com/soyacen/txrelay"
)

type inProcessDial func() (net.Conn, error)

func (f inProcessDial) InProcessConn() (net.Conn, error) { return f() }

// newStalledConnection accepts a NATS connection without sending INFO.
func newStalledConnection(t *testing.T) (Config, <-chan net.Conn) {
	t.Helper()
	peers := make(chan net.Conn, 1)
	cfg := Config{
		URL: nats.DefaultURL, ConnectTimeout: 5 * time.Second,
		Options: []nats.Option{nats.InProcessServer(inProcessDial(func() (net.Conn, error) {
			client, server := net.Pipe()
			select {
			case peers <- server:
			default:
				client.Close()
				server.Close()
			}
			return client, nil
		}))},
	}
	return cfg, peers
}

func waitPeer(t *testing.T, peers <-chan net.Conn) net.Conn {
	t.Helper()
	select {
	case peer := <-peers:
		t.Cleanup(func() { _ = peer.Close() })
		return peer
	case <-time.After(2 * time.Second):
		t.Fatal("connection did not start")
		return nil
	}
}

func assertPeerClosed(t *testing.T, peer net.Conn) {
	t.Helper()
	_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("initial socket still open: %v", err)
	}
}

func waitResult(t *testing.T, done <-chan error, want error) {
	t.Helper()
	select {
	case err := <-done:
		if !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("operation did not respond to cancellation")
	}
}

func TestProducerSendDeadlineCancelsHandshake(t *testing.T) {
	cfg, peers := newStalledConnection(t)
	cfg.MessageTimeout = 100 * time.Millisecond
	p, err := NewProducer(ProducerConfig{Config: cfg, Stream: "ORDERS", Subject: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	event := cloudevents.NewEvent()
	event.SetID("first")
	event.SetSource("/orders")
	event.SetType("order.created")
	done := make(chan error, 1)
	go func() { done <- p.Send(t.Context(), nil, &event) }()
	peer := waitPeer(t, peers)
	waitResult(t, done, context.DeadlineExceeded)
	assertPeerClosed(t, peer)
}

func TestConsumerRunCancellationClosesHandshake(t *testing.T) {
	cfg, peers := newStalledConnection(t)
	registry, err := txrelay.NewRegistry(orderHandler{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewConsumer(ConsumerConfig{Config: cfg, Stream: "ORDERS", Durable: "worker"}, txrelay.Receiver{
		Handlers: registry, Store: receiptStore(func(context.Context, txrelay.Receipt) error { return nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	peer := waitPeer(t, peers)
	cancel()
	waitResult(t, done, nil)
	assertPeerClosed(t, peer)
}

func TestProducerWaiterCancellationAndCloseDuringConnect(t *testing.T) {
	cfg, peers := newStalledConnection(t)
	p, err := NewProducer(ProducerConfig{Config: cfg, Stream: "ORDERS", Subject: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	open := func(ctx context.Context) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := p.open(ctx)
			done <- err
		}()
		return done
	}
	first := open(t.Context())
	peer := waitPeer(t, peers)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	waitResult(t, open(ctx), context.DeadlineExceeded)
	select {
	case extra := <-peers:
		extra.Close()
		t.Fatal("waiting sender started another connection")
	default:
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	waitResult(t, first, errProducerClosed)
	assertPeerClosed(t, peer)
	waitResult(t, open(t.Context()), errProducerClosed)
}
