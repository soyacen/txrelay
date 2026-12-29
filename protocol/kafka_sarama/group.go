package kafka_sarama

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/IBM/sarama"
	"github.com/cloudevents/sdk-go/protocol/kafka_sarama/v2"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/soyacen/txrelay"
	"github.com/soyacen/txrelay/internal/cewire"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
)

const sessionRestartBackoff = 5 * time.Second

// GroupConfig identifies one module consumer pipeline.
type GroupConfig struct {
	GroupID        string
	Topics         []string
	MessageTimeout time.Duration
	Component      string
}

// Observer reports the lifecycle of Kafka receipt processing.
type Observer interface {
	RegisterComponent(string)
	SetReady(string, bool, string)
	Heartbeat(string)
	BeginWork(string)
	EndWork(string)
}

// Group receives CloudEvents into a durable Inbox before marking offsets.
type Group struct {
	group          sarama.ConsumerGroup
	topics         []string
	messageTimeout time.Duration
	component      string
	receiver       messageReceiver
	state          Observer
	logger         *slog.Logger
	hardCtx        context.Context
	cancelHard     context.CancelFunc
}

// NewGroup creates a Sarama consumer group for one module's topics and group
// name. A module pipeline is the unit of Inbox idempotency, so its group name
// must be stable and unique across modules.
func NewGroup(kafkaConfig Config, groupConfig GroupConfig, receiver txrelay.Receiver, state Observer, logger *slog.Logger) (*Group, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if len(groupConfig.Topics) == 0 {
		return nil, fmt.Errorf("txrelay: consumer group %s has no topics", groupConfig.GroupID)
	}
	if groupConfig.GroupID == "" {
		return nil, fmt.Errorf("txrelay: consumer group id must not be empty")
	}
	if groupConfig.MessageTimeout <= 0 {
		groupConfig.MessageTimeout = 30 * time.Second
	}
	if groupConfig.Component == "" {
		groupConfig.Component = groupConfig.GroupID
	}
	if receiver.Store == nil || receiver.Handlers == nil {
		return nil, errors.New("txrelay: consumer requires an inbox and registry")
	}
	saramaConfig, err := NewConfig(groupConfig.GroupID+"-consumer", kafkaConfig)
	if err != nil {
		return nil, err
	}
	group, err := sarama.NewConsumerGroup(kafkaConfig.Brokers, groupConfig.GroupID, saramaConfig)
	if err != nil {
		return nil, err
	}
	hardCtx, cancelHard := context.WithCancel(context.Background())
	return &Group{
		group:          group,
		topics:         append([]string(nil), groupConfig.Topics...),
		messageTimeout: groupConfig.MessageTimeout,
		component:      groupConfig.Component,
		receiver:       receiver,
		state:          state,
		logger:         logger,
		hardCtx:        hardCtx,
		cancelHard:     cancelHard,
	}, nil
}

// Run consumes until ctx is cancelled. A session error restarts the consumer
// group after a short backoff so a transient database failure is
// retried from the last committed offset.
func (g *Group) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if g.hardCtx != nil {
		if g.hardCtx.Err() != nil {
			return nil
		}
		stop := context.AfterFunc(g.hardCtx, cancel)
		defer stop()
	}
	go g.logGroupErrors(ctx)

	handler := &groupHandler{
		messageTimeout: g.messageTimeout,
		component:      g.component,
		receiver:       g.receiver,
		state:          g.state,
		logger:         g.logger,
		hardCtx:        g.hardCtx,
	}
	if g.state != nil {
		g.state.RegisterComponent(g.component)
		defer g.state.SetReady(g.component, false, "consumer stopped")
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		if err := g.group.Consume(ctx, g.topics, handler); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, sarama.ErrClosedConsumerGroup) {
				return err
			}
			if g.state != nil {
				g.state.SetReady(g.component, false, err.Error())
			}
			g.logger.Error(
				"txrelay: consumer group session failed",
				"topics", g.topics,
				"error", err,
			)
		}
		if !waitRestart(ctx) {
			return nil
		}
	}
}

func waitRestart(ctx context.Context) bool {
	timer := time.NewTimer(sessionRestartBackoff)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (g *Group) logGroupErrors(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case err, ok := <-g.group.Errors():
			if !ok {
				return
			}
			g.logger.ErrorContext(ctx, "txrelay consumer group error", "error", err)
		}
	}
}

// ForceStop cancels in-flight receipt writes after the caller’s drain deadline.
func (g *Group) ForceStop() {
	if g == nil || g.cancelHard == nil {
		return
	}
	g.cancelHard()
}

// Close leaves the consumer group and closes its client.
func (g *Group) Close() error {
	if g == nil || g.group == nil {
		return nil
	}
	g.ForceStop()
	return g.group.Close()
}

type groupHandler struct {
	messageTimeout time.Duration
	component      string
	receiver       messageReceiver
	state          Observer
	logger         *slog.Logger
	hardCtx        context.Context
}

type messageReceiver interface {
	Receive(ctx context.Context, position txrelay.Position, event *cloudevents.Event) error
}

func (h *groupHandler) Setup(sarama.ConsumerGroupSession) error {
	if h.state != nil {
		h.state.SetReady(h.component, true, "")
	}
	return nil
}
func (h *groupHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *groupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		// Check cancellation before receiving so prefetched messages do not
		// start new work after SIGTERM. An already executing handleMessage
		// completes under its own timeout.
		if session.Context().Err() != nil {
			return nil
		}
		select {
		case <-session.Context().Done():
			return nil
		case message, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			if session.Context().Err() != nil {
				return nil
			}
			if err := h.handleMessage(session, message); err != nil {
				// The message is intentionally not marked. Returning an error
				// ends the session so the offset is retried from the last
				// committed position.
				return err
			}
		}
	}
}

func (h *groupHandler) handleMessage(session sarama.ConsumerGroupSession, message *sarama.ConsumerMessage) error {
	if h.hardCtx != nil && h.hardCtx.Err() != nil {
		return h.hardCtx.Err()
	}
	if message.Offset < 0 {
		return fmt.Errorf("txrelay Kafka: invalid offset %d", message.Offset)
	}
	// Sarama cancels the session context on shutdown and rebalance. An
	// in-flight message must still finish (or hit its own timeout) so the
	// receipt can commit before the offset is marked.
	ctx, cancel := h.processingContext(session.Context())
	defer cancel()
	if h.state != nil {
		h.state.BeginWork(h.component)
		defer h.state.EndWork(h.component)
		h.state.Heartbeat(h.component)
	}

	carrier := propagation.MapCarrier{}
	// The Kafka binding lowercases keys and collapses duplicate headers.
	// Reject ambiguous identities before that conversion.
	ambiguous := false
	for _, header := range message.Headers {
		if header == nil {
			ambiguous = true
			continue
		}
		name := strings.ToLower(string(header.Key))
		if _, seen := carrier[name]; seen && (name == "content-type" || strings.HasPrefix(name, "ce_")) {
			ambiguous = true
		}
		carrier.Set(name, string(header.Value))
	}
	ctx = propagation.TraceContext{}.Extract(ctx, carrier)
	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier)

	var event *cloudevents.Event
	if !ambiguous {
		event = cewire.Decode(ctx, kafka_sarama.NewMessageFromConsumerMessage(message))
	}

	ctx, span := otel.Tracer("github.com/soyacen/txrelay/protocol/kafka_sarama").Start(ctx, "txrelay.inbox.receive")
	defer span.End()
	span.SetAttributes(
		attribute.String("messaging.destination.name", message.Topic),
		attribute.Int("messaging.kafka.partition", int(message.Partition)),
		attribute.Int64("messaging.kafka.offset", message.Offset),
	)
	traceContext := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, traceContext)
	sequence := uint64(message.Offset)
	position := txrelay.Position{
		Protocol: "kafka", Destination: message.Topic, Partition: message.Partition, Sequence: &sequence,
		Key: message.Key, Trace: traceContext,
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := h.receiver.Receive(ctx, position, event); err != nil {
		span.SetStatus(codes.Error, "persist inbox receipt failed")
		if h.state != nil {
			h.state.SetReady(h.component, false, "inbox receipt write failed")
		}
		h.logger.ErrorContext(ctx, "txrelay failed to receive event", "topic", message.Topic,
			"partition", message.Partition, "offset", message.Offset, "error", err)
		return err
	}
	session.MarkMessage(message, "")
	return nil
}

func (h *groupHandler) processingContext(sessionCtx context.Context) (context.Context, context.CancelFunc) {
	ctx := context.WithoutCancel(sessionCtx)
	var cancel context.CancelFunc
	if h.messageTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, h.messageTimeout)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	if h.hardCtx != nil {
		stop := context.AfterFunc(h.hardCtx, cancel)
		return ctx, func() {
			stop()
			cancel()
		}
	}
	return ctx, cancel
}
