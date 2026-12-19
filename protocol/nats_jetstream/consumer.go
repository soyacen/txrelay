package nats_jetstream

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	cejetstream "github.com/cloudevents/sdk-go/protocol/nats_jetstream/v3"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/soyacen/txrelay"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
)

var errConsumerConfig = errors.New("txrelay JetStream: expected a durable pull consumer with explicit ack, MaxAckPending=1, and unlimited redelivery")

// ConsumerConfig identifies a preprovisioned durable pull consumer.
type ConsumerConfig struct {
	Config
	Stream  string
	Durable string
}

// Consumer persists deliveries to an Inbox before acknowledging them.
type Consumer struct {
	cfg      ConsumerConfig
	receiver txrelay.Receiver
}

// NewConsumer binds a JetStream consumer to a durable receiver.
func NewConsumer(cfg ConsumerConfig, receiver txrelay.Receiver) (*Consumer, error) {
	config, err := cfg.Config.validate()
	if err != nil {
		return nil, err
	}
	cfg.Config = config
	if !validName(cfg.Stream) || !validName(cfg.Durable) {
		return nil, errors.New("txrelay JetStream: invalid stream or durable name")
	}
	if receiver.Store == nil || receiver.Handlers == nil {
		return nil, errors.New("txrelay JetStream: consumer requires an inbox and registry")
	}
	return &Consumer{cfg: cfg, receiver: receiver}, nil
}

// Run binds the durable consumer and retries transient failures until canceled.
func (c *Consumer) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		err := c.run(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, errBrokerURL) || errors.Is(err, errConsumerConfig) || errors.Is(err, jetstream.ErrNotPullConsumer) {
			return err
		}
		c.cfg.Logger.WarnContext(ctx, "txrelay JetStream consumer restarting", "stream", c.cfg.Stream,
			"durable", c.cfg.Durable, "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(retryDelay):
		}
	}
	return nil
}

func (c *Consumer) run(ctx context.Context) error {
	conn, js, err := c.cfg.Config.connect(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	bindCtx, cancel := context.WithTimeout(ctx, c.cfg.ConnectTimeout)
	consumer, err := js.Consumer(bindCtx, c.cfg.Stream, c.cfg.Durable)
	cancel()
	if err != nil {
		return fmt.Errorf("bind JetStream consumer: %w", err)
	}
	cfg := consumer.CachedInfo().Config
	if err := c.validateConsumer(cfg); err != nil {
		return err
	}

	pullTimeout := jetstream.DefaultExpires
	if cfg.MaxRequestExpires > 0 {
		pullTimeout = min(pullTimeout, cfg.MaxRequestExpires)
	}
	for ctx.Err() == nil {
		pullCtx, cancel := context.WithTimeout(ctx, pullTimeout)
		msg, err := consumer.Next(jetstream.FetchContext(pullCtx))
		timedOut := errors.Is(pullCtx.Err(), context.DeadlineExceeded)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, nats.ErrTimeout) || (err != nil && timedOut) {
			continue
		}
		if err != nil {
			return fmt.Errorf("receive JetStream delivery: %w", err)
		}
		if err := c.receive(ctx, msg); err != nil {
			return err
		}
	}
	return nil
}

func (c *Consumer) validateConsumer(cfg jetstream.ConsumerConfig) error {
	if cfg.Durable != c.cfg.Durable || cfg.AckPolicy != jetstream.AckExplicitPolicy ||
		cfg.MaxAckPending != 1 || cfg.MaxDeliver != -1 || cfg.HeadersOnly {
		return errConsumerConfig
	}
	return nil
}

func (c *Consumer) receive(ctx context.Context, msg jetstream.Msg) error {
	metadata, err := msg.Metadata()
	if err != nil {
		return errors.Join(fmt.Errorf("read JetStream delivery metadata: %w", err), msg.NakWithDelay(retryDelay))
	}

	workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.MessageTimeout)
	defer cancel()
	carrier := propagation.MapCarrier{}
	for name, values := range msg.Headers() {
		if len(values) != 0 {
			carrier.Set(strings.ToLower(name), values[0])
		}
	}
	workCtx = propagation.TraceContext{}.Extract(workCtx, carrier)
	workCtx = otel.GetTextMapPropagator().Extract(workCtx, carrier)
	workCtx, span := otel.Tracer(tracerName).Start(workCtx, "txrelay.inbox.receive")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", msg.Subject()), attribute.String("messaging.nats.stream", metadata.Stream))
	traceContext := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(workCtx, traceContext)

	key, validKey := decodeOrderingKey(msg.Headers())
	var event *cloudevents.Event
	if validKey {
		event = decodeEvent(workCtx, msg)
	}
	position := txrelay.Position{
		Protocol: "nats_jetstream", Destination: metadata.Stream, Sequence: &metadata.Sequence.Stream,
		Key: key, Trace: traceContext,
	}
	if err := c.receiver.Receive(workCtx, position, event); err != nil {
		return errors.Join(err, msg.NakWithDelay(retryDelay))
	}
	ackCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), settlementTimeout)
	defer stop()
	if err := msg.DoubleAck(ackCtx); err != nil {
		return fmt.Errorf("confirm JetStream delivery: %w", err)
	}
	return nil
}

// An absent ordering key is permitted. A present header must contain exactly
// one nonempty, canonical Base64 key within the storage limit.
func decodeOrderingKey(headers nats.Header) ([]byte, bool) {
	var key []byte
	for name, values := range headers {
		if !strings.EqualFold(name, orderingKey) {
			continue
		}
		if key != nil || len(values) != 1 || len(values[0]) == 0 ||
			len(values[0]) > base64.RawStdEncoding.EncodedLen(512) {
			return nil, false
		}
		decoded, err := base64.RawStdEncoding.Strict().DecodeString(values[0])
		if err != nil || len(decoded) == 0 || len(decoded) > 512 ||
			base64.RawStdEncoding.EncodeToString(decoded) != values[0] {
			return nil, false
		}
		key = decoded
	}
	return key, true
}

// The SDK processes fields in wire order. Reject unsupported versions and
// ambiguous payloads before it interprets cached data as a Base64 string.
func validEnvelope(data []byte) bool {
	if !utf8.Valid(data) {
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return false
	}
	var version string
	var value json.RawMessage
	seen := make(map[string]bool)
	for dec.More() {
		token, err := dec.Token()
		name, ok := token.(string)
		if err != nil || !ok || name == "" || seen[name] {
			return false
		}
		seen[name] = true
		if name == "specversion" {
			if dec.Decode(&version) != nil || version != cloudevents.VersionV1 {
				return false
			}
			continue
		}
		if dec.Decode(&value) != nil || (name == "data_base64" && value[0] != '"') {
			return false
		}
	}
	if token, err := dec.Token(); err != nil || token != json.Delim('}') || version == "" || (seen["data"] && seen["data_base64"]) {
		return false
	}
	_, err := dec.Token()
	return err == io.EOF
}

func binaryContentType(headers nats.Header) (string, bool) {
	var contentType string
	for name, values := range headers {
		// The binary binding reads the first value of every header.
		if len(values) == 0 {
			return "", false
		}
		if strings.EqualFold(name, "content-type") || strings.EqualFold(name, "ce-datacontenttype") {
			for _, value := range values {
				value = strings.TrimSpace(value)
				if value == "" || (contentType != "" && contentType != value) {
					return "", false
				}
				contentType = value
			}
		}
	}
	return contentType, true
}

func decodeEvent(ctx context.Context, msg jetstream.Msg) *cloudevents.Event {
	if values, ok := msg.Headers()["ce-specversion"]; ok && (len(values) != 1 || values[0] != cloudevents.VersionV1) {
		return nil
	}
	message := cejetstream.NewMessage(msg)
	binary := message.ReadEncoding() == binding.EncodingBinary
	var contentType string
	if binary {
		var valid bool
		contentType, valid = binaryContentType(msg.Headers())
		if !valid {
			return nil
		}
	} else if !validEnvelope(msg.Data()) {
		return nil
	}
	event, err := binding.ToEvent(ctx, message)
	if err != nil || event == nil {
		return nil
	}
	if contentType != "" {
		event.SetDataContentType(contentType)
	}
	if txrelay.ValidateEvent(event) != nil {
		return nil
	}
	if binary && len(event.Data()) != 0 {
		originalMediaType := event.DataMediaType()
		mediaType := strings.ToLower(originalMediaType)
		switch mediaType {
		case "application/json", "text/json", "application/cloudevents+json", "application/cloudevents-batch+json":
			if !json.Valid(event.Data()) || !utf8.Valid(event.Data()) {
				return nil
			}
			// The SDK's structured decoder recognizes these media types
			// case-sensitively. Keep the original media type and bytes.
			event.DataBase64 = originalMediaType != mediaType
		default:
			if strings.HasSuffix(mediaType, "+json") && (!json.Valid(event.Data()) || !utf8.Valid(event.Data())) {
				return nil
			}
			// The binary binding does not set DataBase64. Preserve arbitrary
			// octets when the event is serialized into structured JSON.
			event.DataBase64 = true
		}
	}
	// Validate the same representation that the Inbox will persist. Decoding
	// and envelope validation alone do not guarantee serializable event data.
	payload, err := json.Marshal(event)
	if err != nil || !utf8.Valid(payload) {
		return nil
	}
	return event
}
