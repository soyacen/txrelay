package txrelay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"go.opentelemetry.io/otel/propagation"
)

var (
	ErrClaimLost = errors.New("txrelay: queue claim lost")
	ErrNotDead   = errors.New("txrelay: row is not a replayable dead letter")
)

type Delivery struct {
	ID       uint64
	Event    *cloudevents.Event
	Position Position
	Token    string
	Attempts int
}

type Stats struct {
	Pending uint64
	Leased  uint64
	Dead    uint64
	Oldest  time.Time
}

type DeadLetter struct {
	ID          uint64
	Position    Position
	EventSource string
	EventID     string
	EventType   string
	Attempts    int
	Reason      string
	Replayable  bool
}

type HandleFunc func(context.Context, Delivery) error

// Queue owns the durability boundary for each delivery attempt.
type Queue interface {
	Claim(context.Context, int, time.Duration, int) ([]Delivery, error)
	Complete(context.Context, Delivery, HandleFunc) error
	// Fail updates only a delivery with a still-valid claim, returning ErrClaimLost otherwise.
	Fail(context.Context, Delivery, time.Duration, bool) error
	Recover(context.Context, int, int) (int64, error)
	Stats(context.Context) (Stats, error)
}

type Options struct {
	BatchSize         int
	MaxAttempts       int
	PollInterval      time.Duration
	ReconcileInterval time.Duration
	AttemptTimeout    time.Duration
	Lease             time.Duration
	RetryBase         time.Duration
	RetryMax          time.Duration
	// ReconcileBusiness may run concurrently in different process replicas.
	ReconcileBusiness func(context.Context) error
	OnResult          func(error)
	Logger            *slog.Logger
}

type Worker struct {
	queue   Queue
	handle  HandleFunc
	options Options
}

func NewWorker(queue Queue, handle HandleFunc, options Options) (*Worker, error) {
	if queue == nil || handle == nil {
		return nil, errors.New("txrelay: worker requires a queue and a handler")
	}
	if options.BatchSize == 0 {
		options.BatchSize = 16
	}
	if options.MaxAttempts == 0 {
		options.MaxAttempts = 10
	}
	if options.PollInterval == 0 {
		options.PollInterval = time.Second
	}
	if options.ReconcileInterval == 0 {
		options.ReconcileInterval = 30 * time.Second
	}
	if options.AttemptTimeout == 0 {
		options.AttemptTimeout = 30 * time.Second
	}
	if options.Lease == 0 {
		options.Lease = 2 * options.AttemptTimeout
	}
	if options.RetryBase == 0 {
		options.RetryBase = time.Second
	}
	if options.RetryMax == 0 {
		options.RetryMax = time.Minute
	}
	if options.Logger == nil {
		options.Logger = slog.Default()
	}
	if options.BatchSize < 1 || options.MaxAttempts < 1 || options.PollInterval <= 0 ||
		options.ReconcileInterval <= 0 || options.AttemptTimeout <= 0 ||
		options.Lease < time.Millisecond || options.Lease <= options.AttemptTimeout ||
		options.RetryBase <= 0 || options.RetryMax < options.RetryBase {
		return nil, errors.New("txrelay: invalid worker options")
	}
	return &Worker{queue: queue, handle: handle, options: options}, nil
}

func RetryDelay(attempt int, base, maximum time.Duration) time.Duration {
	if base <= 0 || maximum <= 0 {
		return 0
	}
	for attempt > 1 && base < maximum {
		if base > maximum/2 {
			return maximum
		}
		base *= 2
		attempt--
	}
	return min(base, maximum)
}

// Drain processes at most one batch, with at most one claimed delivery per ordered stream.
func (w *Worker) Drain(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	deliveries, err := w.queue.Claim(ctx, w.options.BatchSize, w.options.Lease, w.options.MaxAttempts)
	if err != nil {
		return 0, err
	}
	var wait sync.WaitGroup
	results := make([]error, len(deliveries))
	for i, delivery := range deliveries {
		wait.Go(func() { results[i] = w.attempt(ctx, delivery) })
	}
	wait.Wait()
	return len(deliveries), errors.Join(results...)
}

func (w *Worker) attempt(ctx context.Context, delivery Delivery) error {
	ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier(delivery.Position.Trace))
	attempt, cancel := context.WithTimeout(ctx, w.options.AttemptTimeout)
	defer cancel()
	err := w.queue.Complete(attempt, delivery, func(ctx context.Context, delivery Delivery) (err error) {
		defer func() {
			if recover() != nil {
				err = errors.New("txrelay: delivery handler panicked")
			}
		}()
		// The lease check may have consumed the entire attempt budget.
		if err := ctx.Err(); err != nil {
			return err
		}
		return w.handle(ctx, delivery)
	})
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	delay := RetryDelay(delivery.Attempts, w.options.RetryBase, w.options.RetryMax)
	dead := delivery.Attempts >= w.options.MaxAttempts
	// ErrClaimLost can originate from business code or a rollback-only
	// transaction. Let Fail check the actual claim before deciding to retry.
	if err := w.queue.Fail(ctx, delivery, delay, dead); err != nil {
		if errors.Is(err, ErrClaimLost) {
			return nil
		}
		return fmt.Errorf("txrelay: persist delivery failure: %w", err)
	}
	w.options.Logger.WarnContext(ctx, "txrelay delivery failed", "row_id", delivery.ID, "attempt", delivery.Attempts, "dead", dead)
	return nil
}

// Reconcile recovers abandoned work, reports backlog, and invokes the optional business reconciliation.
func (w *Worker) Reconcile(ctx context.Context) (Stats, error) {
	recovered, recoverErr := w.queue.Recover(ctx, w.options.BatchSize, w.options.MaxAttempts)
	stats, statsErr := w.queue.Stats(ctx)
	if recovered > 0 || stats.Dead > 0 || stats.Pending > 0 {
		w.options.Logger.InfoContext(ctx, "txrelay queue status", "recovered", recovered, "pending", stats.Pending, "leased", stats.Leased, "dead", stats.Dead, "oldest", stats.Oldest)
	}
	var businessErr error
	if w.options.ReconcileBusiness != nil {
		businessErr = w.options.ReconcileBusiness(ctx)
	}
	return stats, errors.Join(recoverErr, statsErr, businessErr)
}

// Run drains and reconciles until cancellation. Ready work keeps the worker busy
// while empty or failed claims back off to the poll interval.
func (w *Worker) Run(ctx context.Context) error {
	poll := time.NewTimer(0)
	defer poll.Stop()
	reconcile := time.NewTicker(w.options.ReconcileInterval)
	defer reconcile.Stop()
	report := func(err error) {
		if ctx.Err() != nil {
			return
		}
		if w.options.OnResult != nil {
			w.options.OnResult(err)
		}
		if err != nil {
			w.options.Logger.ErrorContext(ctx, "txrelay queue operation failed", "error", err)
		}
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return nil
		case <-poll.C:
			job, cancel := context.WithTimeout(ctx, w.options.Lease)
			count, err := w.Drain(job)
			cancel()
			report(err)
			if count > 0 && err == nil {
				poll.Reset(0)
			} else {
				poll.Reset(w.options.PollInterval)
			}
		case <-reconcile.C:
			job, cancel := context.WithTimeout(ctx, w.options.Lease)
			_, err := w.Reconcile(job)
			cancel()
			report(err)
		}
	}
	return nil
}
