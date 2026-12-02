// Package txrelay coordinates transactional event publication and durable consumption.
package txrelay

import (
	"context"
	"errors"
	"fmt"

	cloudevents "github.com/cloudevents/sdk-go/v2"
)

// ValidateEvent checks the CloudEvents 1.0 envelope and the storage limits.
func ValidateEvent(event *cloudevents.Event) error {
	if event == nil || event.Context == nil || event.SpecVersion() != cloudevents.VersionV1 {
		return errors.New("txrelay: expected CloudEvents 1.0")
	}
	if err := event.Validate(); err != nil {
		return fmt.Errorf("txrelay: invalid CloudEvent: %w", err)
	}
	if len(event.Source()) > 1024 || len(event.ID()) > 512 || len(event.Type()) > 512 {
		return errors.New("txrelay: CloudEvent identity or type exceeds storage limits")
	}
	return nil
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
	if ValidateEvent(event) != nil {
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
