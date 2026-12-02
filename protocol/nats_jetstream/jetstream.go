// Package nats_jetstream publishes and receives CloudEvents through NATS JetStream.
package nats_jetstream

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	cejetstream "github.com/cloudevents/sdk-go/protocol/nats_jetstream/v3"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/binding/format"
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

func (cfg Config) connect() (*nats.Conn, jetstream.JetStream, error) {
	opts := append([]nats.Option(nil), cfg.Options...)
	opts = append(opts, nats.Timeout(cfg.ConnectTimeout), nats.MaxReconnects(-1))
	conn, err := nats.Connect(cfg.URL, opts...)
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

func encode(ctx context.Context, subject string, key []byte, event *cloudevents.Event) (*nats.Msg, error) {
	if err := txrelay.ValidateEvent(event); err != nil {
		return nil, err
	}
	if len(key) > 512 {
		return nil, errors.New("txrelay JetStream: ordering key exceeds 512 bytes")
	}
	var body bytes.Buffer
	headers, err := cejetstream.WriteMsg(binding.WithForceStructured(ctx), binding.ToMessage(event), &body)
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
