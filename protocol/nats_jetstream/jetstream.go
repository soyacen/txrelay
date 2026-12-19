// Package nats_jetstream publishes and receives CloudEvents through NATS JetStream.
package nats_jetstream

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	cejetstream "github.com/cloudevents/sdk-go/protocol/nats_jetstream/v3"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/binding/format"
	"github.com/cloudevents/sdk-go/v2/binding/utils"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/soyacen/txrelay"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

var errBrokerURL = errors.New("txrelay JetStream: invalid broker URL")

const (
	orderingKey       = "Txrelay-Ordering-Key"
	settlementTimeout = 5 * time.Second
	retryDelay        = time.Second
	tracerName        = "github.com/soyacen/txrelay/protocol/nats_jetstream"
)

// Config configures an adapter connection. Use Options for authentication and TLS.
type Config struct {
	URL            string
	Options        []nats.Option
	ConnectTimeout time.Duration
	MessageTimeout time.Duration
	Logger         *slog.Logger
}

func (cfg Config) validate() (Config, error) {
	if strings.TrimSpace(cfg.URL) == "" {
		return cfg, errors.New("txrelay JetStream: broker URL is required")
	}
	if cfg.ConnectTimeout < 0 || cfg.MessageTimeout < 0 {
		return cfg, errors.New("txrelay JetStream: invalid timeout")
	}
	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = 10 * time.Second
	}
	if cfg.MessageTimeout == 0 {
		cfg.MessageTimeout = 10 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	cfg.Options = append([]nats.Option(nil), cfg.Options...)
	return cfg, nil
}

func validName(name string) bool {
	return name != "" && len(name) <= 1024 && !strings.ContainsAny(name, ".*>/\\ \t\r\n")
}

func (cfg Config) connect(ctx context.Context) (*nats.Conn, jetstream.JetStream, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.ConnectTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	attempt := &connectAttempt{ctx: ctx}
	opts := append([]nats.Option(nil), cfg.Options...)
	opts = append(opts, nats.Timeout(cfg.ConnectTimeout), nats.MaxReconnects(-1), attempt.configure)
	type result struct {
		conn *nats.Conn
		err  error
	}
	results := make(chan result)
	go func() {
		conn, err := nats.Connect(cfg.URL, opts...)
		attempt.finish()
		select {
		case results <- result{conn, err}:
		case <-ctx.Done():
			if conn != nil {
				conn.Close()
			}
		}
	}()
	var conn *nats.Conn
	var err error
	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case r := <-results:
		conn, err = r.conn, r.err
	}
	if ctx.Err() != nil {
		if conn != nil {
			conn.Close()
		}
		return nil, nil, ctx.Err()
	}
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			return nil, nil, errBrokerURL
		}
		return nil, nil, fmt.Errorf("connect to NATS: %w", err)
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	return conn, js, nil
}

// connectAttempt cancels sockets during the initial NATS handshake. Once
// connected, the dialer is independent of the initiating request's context,
// so later automatic reconnects can use the normal connection options.
type connectAttempt struct {
	mu   sync.Mutex
	ctx  context.Context
	stop func() bool
}

func (a *connectAttempt) configure(opts *nats.Options) error {
	if opts.InProcessServer != nil {
		opts.InProcessServer = &initialInProcess{provider: opts.InProcessServer, attempt: a}
		return nil
	}
	dialer := opts.CustomDialer
	if dialer == nil {
		d := net.Dialer{Timeout: opts.Timeout}
		if opts.Dialer != nil {
			d = *opts.Dialer
		}
		if opts.AllowMultipathTCP != nil {
			d.SetMultipathTCP(*opts.AllowMultipathTCP)
		}
		dialer = &d
		// Let DialContext resolve DNS within the connection deadline.
		opts.SkipHostLookup = true
	}
	opts.CustomDialer = &initialDialer{dialer: dialer, attempt: a}
	return nil
}

func (a *connectAttempt) context() context.Context {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ctx
}

func (a *connectAttempt) track(conn net.Conn, err error) (net.Conn, error) {
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ctx != nil {
		if err := a.ctx.Err(); err != nil {
			conn.Close()
			return nil, err
		}
		if a.stop != nil {
			a.stop()
		}
		a.stop = context.AfterFunc(a.ctx, func() { conn.Close() })
	}
	return conn, nil
}

func (a *connectAttempt) finish() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stop != nil {
		a.stop()
		a.stop = nil
	}
	a.ctx = nil
}

type initialDialer struct {
	dialer  nats.CustomDialer
	attempt *connectAttempt
}

func (d *initialDialer) Dial(network, address string) (net.Conn, error) {
	if ctx := d.attempt.context(); ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// A custom NATS dialer may inherit DialContext from net.Dialer
		// but implement its routing or handshake only in Dial.
		if dialer, ok := d.dialer.(*net.Dialer); ok {
			return d.attempt.track(dialer.DialContext(ctx, network, address))
		}
	}
	return d.attempt.track(d.dialer.Dial(network, address))
}

func (d *initialDialer) SkipTLSHandshake() bool {
	dialer, ok := d.dialer.(interface{ SkipTLSHandshake() bool })
	return ok && dialer.SkipTLSHandshake()
}

type initialInProcess struct {
	provider nats.InProcessConnProvider
	attempt  *connectAttempt
}

func (d *initialInProcess) InProcessConn() (net.Conn, error) {
	return d.attempt.track(d.provider.InProcessConn())
}

func encode(ctx context.Context, subject string, key []byte, event *cloudevents.Event) (*nats.Msg, error) {
	payload, err := txrelay.MarshalEvent(event)
	if err != nil {
		return nil, err
	}
	if len(key) > 512 {
		return nil, errors.New("txrelay JetStream: ordering key exceeds 512 bytes")
	}
	var body bytes.Buffer
	headers, err := cejetstream.WriteMsg(binding.WithForceStructured(ctx), utils.NewStructuredMessage(format.JSON, bytes.NewReader(payload)), &body)
	if err != nil {
		return nil, fmt.Errorf("encode JetStream CloudEvent: %w", err)
	}
	if headers == nil {
		headers = make(nats.Header)
	}
	headers.Set("Content-Type", format.JSON.MediaType())
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	propagation.TraceContext{}.Inject(ctx, carrier)
	for name, value := range carrier {
		headers.Set(name, value)
	}
	if len(key) != 0 {
		headers.Set(orderingKey, base64.RawStdEncoding.EncodeToString(key))
	}
	return &nats.Msg{Subject: subject, Header: headers, Data: body.Bytes()}, nil
}
