// Package txrelay coordinates transactional event publication and durable consumption.
package txrelay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	cloudevents "github.com/cloudevents/sdk-go/v2"
)

// ValidateEvent checks the CloudEvents 1.0 envelope and the storage limits.
func ValidateEvent(event *cloudevents.Event) error {
	return validateEvent(event, new(cloudevents.EventContextV1))
}

func eventContextV1(event *cloudevents.Event) *cloudevents.EventContextV1 {
	if event == nil {
		return nil
	}
	ctx, _ := event.Context.(*cloudevents.EventContextV1)
	return ctx
}

func validateEvent(event *cloudevents.Event, checked *cloudevents.EventContextV1) error {
	ctx := eventContextV1(event)
	if ctx == nil {
		return errors.New("txrelay: expected CloudEvents 1.0")
	}
	if err := event.Validate(); err != nil {
		return fmt.Errorf("txrelay: invalid CloudEvent: %w", err)
	}
	if len(event.Source()) > 1024 || len(event.ID()) > 512 || len(event.Type()) > 512 {
		return errors.New("txrelay: CloudEvent identity or type exceeds storage limits")
	}
	if !utf8.ValidString(event.Source()) || !utf8.ValidString(event.ID()) || !utf8.ValidString(event.Type()) ||
		!utf8.ValidString(event.Subject()) || !utf8.ValidString(event.DataContentType()) {
		return errors.New("txrelay: invalid UTF-8 in CloudEvent attributes")
	}
	if timestamp := event.Time(); !timestamp.IsZero() {
		// The SDK serializes timestamps in UTC.
		if _, err := timestamp.UTC().MarshalText(); err != nil {
			return fmt.Errorf("txrelay: invalid CloudEvent time: %w", err)
		}
	}
	// Rebuild extensions on a private copy so the wire representation uses
	// the same normalized values that passed validation.
	*checked = *ctx
	checked.Extensions = nil
	for name, value := range ctx.Extensions {
		if strings.EqualFold(name, "data") || strings.EqualFold(name, "data_base64") {
			return errors.New("txrelay: extension conflicts with CloudEvent data")
		}
		if name != strings.ToLower(name) {
			return fmt.Errorf("txrelay: noncanonical CloudEvent extension name %q", name)
		}
		// An application can populate the SDK context directly, bypassing
		// Event.SetExtension's checks for reserved names and attribute types.
		if err := checked.SetExtension(name, value); err != nil {
			return fmt.Errorf("txrelay: invalid CloudEvent extension %q: %w", name, err)
		}
		if str, ok := checked.Extensions[name].(string); ok && !utf8.ValidString(str) {
			return fmt.Errorf("txrelay: invalid UTF-8 in CloudEvent extension %q", name)
		}
	}
	media := strings.ToLower(strings.TrimSpace(event.DataMediaType()))
	if event.DataEncoded != nil && (media == "application/json" || media == "text/json" || strings.HasSuffix(media, "+json")) {
		if !utf8.Valid(event.Data()) || !json.Valid(event.Data()) {
			return errors.New("txrelay: invalid CloudEvent JSON data")
		}
	}
	return nil
}

// MarshalEvent encodes a validated structured envelope without changing the
// caller's event. Binary bindings can leave raw octets in DataEncoded.
func MarshalEvent(event *cloudevents.Event) ([]byte, error) {
	var checked cloudevents.EventContextV1
	if err := validateEvent(event, &checked); err != nil {
		return nil, err
	}
	envelope := *event
	envelope.Context = &checked
	if data := event.DataEncoded; data != nil && !event.DataBase64 {
		// The SDK lowercases JSON media types on write but matches them
		// case-sensitively on read. Use data_base64 for ambiguous encodings.
		switch event.DataMediaType() {
		case "application/json", "text/json", "application/cloudevents+json", "application/cloudevents-batch+json":
		case "":
			envelope.DataBase64 = !utf8.Valid(data) || !json.Valid(data)
		default:
			envelope.DataBase64 = true
		}
	}
	payload, err := json.Marshal(&envelope)
	if err != nil {
		return nil, fmt.Errorf("encode CloudEvent: %w", err)
	}
	if !utf8.Valid(payload) {
		return nil, errors.New("txrelay: invalid UTF-8 in CloudEvent envelope")
	}
	return payload, nil
}

// Position describes a broker record. Each protocol, destination and
// partition uses either a broker sequence for every record or nil Sequence
// for every record to order deliveries by receipt commit.
type Position struct {
	Protocol    string
	Destination string
	Partition   int32
	Sequence    *uint64
	Key         []byte
	// Trace carries the W3C trace context through durable storage.
	Trace map[string]string
}

// Receipt is a durable input. Invalid receipts can be deduplicated when the
// transport supplies a broker sequence.
type Receipt struct {
	Position    Position
	Event       *cloudevents.Event
	Disposition Disposition
}

type Disposition uint8

const (
	Accepted Disposition = iota
	Ignored
	Invalid
)

type ReceiptStore interface {
	Receive(context.Context, Receipt) error
}

type Handler interface {
	EventTypes() []string
	Handle(context.Context, *cloudevents.Event) error
}

type Registry struct {
	handlers map[string]Handler
}

func NewRegistry(handlers ...Handler) (*Registry, error) {
	registry := &Registry{handlers: make(map[string]Handler)}
	for _, handler := range handlers {
		if handler == nil {
			continue
		}
		for _, kind := range handler.EventTypes() {
			if _, exists := registry.handlers[kind]; exists || kind == "" {
				return nil, fmt.Errorf("txrelay: invalid or duplicate handler type %q", kind)
			}
			registry.handlers[kind] = handler
		}
	}
	return registry, nil
}

func (r *Registry) Resolve(kind string) (Handler, bool) {
	handler, found := r.handlers[kind]
	return handler, found
}

func (r *Registry) Handle(ctx context.Context, delivery Delivery) error {
	if eventContextV1(delivery.Event) == nil {
		return errors.New("txrelay: missing delivery event")
	}
	handler, found := r.Resolve(delivery.Event.Type())
	if !found {
		return errors.New("txrelay: handler unavailable")
	}
	return handler.Handle(ctx, delivery.Event)
}

// Receiver classifies broker records and persists them before the caller acknowledges them.
type Receiver struct {
	Store    ReceiptStore
	Handlers *Registry
	Validate func(*cloudevents.Event) error
}

func (r Receiver) Receive(ctx context.Context, position Position, event *cloudevents.Event) error {
	if r.Store == nil || r.Handlers == nil {
		return errors.New("txrelay: consumer requires an inbox and registry")
	}
	receipt := Receipt{Position: position, Event: event, Disposition: Accepted}
	if _, err := MarshalEvent(event); err != nil {
		receipt.Event = nil
		receipt.Disposition = Invalid
	} else if _, found := r.Handlers.Resolve(event.Type()); !found {
		receipt.Disposition = Ignored
	} else if r.Validate != nil && r.Validate(event) != nil {
		receipt.Event = nil
		receipt.Disposition = Invalid
	}
	return r.Store.Receive(ctx, receipt)
}
