package nats_jetstream

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/nats-io/nats.go"
	"github.com/soyacen/txrelay"
)

// A custom NATS dialer may embed net.Dialer for TCP settings while
// implementing routing or a transport handshake in its own Dial method.
type routedDialer struct {
	net.Dialer
	err error
}

func (d *routedDialer) Dial(string, string) (net.Conn, error) { return nil, d.err }

func TestInitialConnectionUsesCustomDial(t *testing.T) {
	routed := errors.New("custom route")
	d := &routedDialer{err: routed}
	attempt := &connectAttempt{ctx: t.Context()}
	opts := nats.Options{CustomDialer: d}
	if err := attempt.configure(&opts); err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"initial", "reconnect"} {
		_, err := opts.CustomDialer.Dial("test", "orders")
		if !errors.Is(err, routed) {
			t.Errorf("%s connection bypassed custom Dial: %v", phase, err)
		}
		attempt.finish()
	}
}

type inProcessDial func() (net.Conn, error)

func (f inProcessDial) InProcessConn() (net.Conn, error) { return f() }

func TestConcurrentSendersShareConnectionFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		release := make(chan struct{})
		unavailable := errors.New("broker unavailable")
		cfg := Config{URL: nats.DefaultURL, Options: []nats.Option{func(*nats.Options) error {
			attempts.Add(1)
			<-release
			return unavailable
		}}}
		p, err := NewProducer(ProducerConfig{Config: cfg, Stream: "ORDERS", Subject: "orders"})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		const callers = 8
		done := make(chan error, callers)
		for range callers {
			go func() {
				_, err := p.open(t.Context())
				done <- err
			}()
		}
		synctest.Wait()
		close(release)
		for range callers {
			waitResult(t, done, unavailable)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("concurrent callers made %d attempts, want 1", got)
		}
		if _, err := p.open(t.Context()); !errors.Is(err, unavailable) || attempts.Load() != 2 {
			t.Fatalf("later call should retry: attempts=%d, err=%v", attempts.Load(), err)
		}
	})
}

func TestCanceledInitiatorDoesNotCancelWaitingSender(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, peers := newStalledConnection(t)
		p, err := NewProducer(ProducerConfig{Config: cfg, Stream: "ORDERS", Subject: "orders"})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first, second := make(chan error, 1), make(chan error, 1)
		go func() {
			_, err := p.open(ctx)
			first <- err
		}()
		peer := waitPeer(t, peers)
		go func() {
			_, err := p.open(t.Context())
			second <- err
		}()
		synctest.Wait()
		cancel()
		waitResult(t, first, context.Canceled)
		assertPeerClosed(t, peer)
		next := waitPeer(t, peers)
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		waitResult(t, second, errProducerClosed)
		assertPeerClosed(t, next)
	})
}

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
