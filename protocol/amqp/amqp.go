// Package amqp publishes and receives CloudEvents over AMQP 1.0.
package amqp

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	wire "github.com/Azure/go-amqp"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/binding/format"
	"github.com/cloudevents/sdk-go/v2/binding/utils"
	"github.com/soyacen/txrelay"
	ceamqp "github.com/soyacen/txrelay/protocol/amqp/internal/cloudeventsamqp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

const (
	orderingKey       = "txrelay-ordering-key"
	settlementTimeout = 5 * time.Second
	reconnectDelay    = time.Second
	tracerName        = "github.com/soyacen/txrelay/protocol/amqp"
)

// Config binds a producer or consumer to one preprovisioned AMQP address.
type Config struct {
	URL            string
	Address        string
	TLSConfig      *tls.Config
	ConnectTimeout time.Duration
	MessageTimeout time.Duration
	Logger         *slog.Logger
}

func (cfg Config) validate() (Config, error) {
	endpoint, err := url.Parse(cfg.URL)
	if err != nil || endpoint.Hostname() == "" || (endpoint.Scheme != "amqp" && endpoint.Scheme != "amqps") {
		return cfg, errors.New("txrelay amqp: expected an amqp or amqps broker URL")
	}
	if strings.TrimSpace(cfg.Address) == "" || len(cfg.Address) > 1024 {
		return cfg, errors.New("txrelay amqp: invalid broker address")
	}
	if cfg.ConnectTimeout < 0 || cfg.MessageTimeout < 0 {
		return cfg, errors.New("txrelay amqp: invalid timeout")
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
	if cfg.TLSConfig != nil {
		cfg.TLSConfig = cfg.TLSConfig.Clone()
	}
	return cfg, nil
}

func (cfg Config) connect(ctx context.Context) (*wire.Conn, *wire.Session, error) {
	options := &wire.ConnOptions{WriteTimeout: settlementTimeout}
	if cfg.TLSConfig != nil {
		options.TLSConfig = cfg.TLSConfig.Clone()
	}
	conn, err := wire.Dial(ctx, cfg.URL, options)
	if err != nil {
		return nil, nil, fmt.Errorf("dial AMQP broker: %w", err)
	}
	session, err := conn.NewSession(ctx, nil)
	if err != nil {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("open AMQP session: %w", err)
	}
	return conn, session, nil
}

func encode(ctx context.Context, key []byte, event *cloudevents.Event) (*wire.Message, error) {
	payload, err := txrelay.MarshalEvent(event)
	if err != nil {
		return nil, err
	}
	if len(key) > 512 {
		return nil, errors.New("txrelay amqp: ordering key exceeds 512 bytes")
	}
	msg := &wire.Message{Header: &wire.MessageHeader{Durable: true}}
	if err := ceamqp.WriteMessage(binding.WithForceStructured(ctx), utils.NewStructuredMessage(format.JSON, bytes.NewReader(payload)), msg); err != nil {
		return nil, fmt.Errorf("encode AMQP CloudEvent: %w", err)
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	propagation.TraceContext{}.Inject(ctx, carrier)
	msg.ApplicationProperties = make(map[string]any, len(carrier)+1)
	for name, value := range carrier {
		msg.ApplicationProperties[name] = value
	}
	if len(key) != 0 {
		msg.ApplicationProperties[orderingKey] = key
	}
	return msg, nil
}
