// Package relay publishes staged invoice.queued events. A fast loop follows the
// dispatch signals written in the confirmation transaction; a slower
// reconciliation pages through the registry so pending events are found even
// if a signal is lost, and retires entries that can no longer produce events.
package relay

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

// Store is what the relay needs from persistence.
type Store interface {
	Signals(ctx context.Context, cursor string, limit int) ([]string, string, error)
	ClearSignal(ctx context.Context, aggregate string) error
	Registered(ctx context.Context, cursor string, limit int) ([]string, string, error)
	Dispatch(ctx context.Context, aggregate string, publisher outbox.Publisher) error
	Status(ctx context.Context, aggregate string) (invoice.Status, time.Time, error)
	Retire(ctx context.Context, aggregate string) error
}

// Config sets the loop cadence and when an unconfirmed reservation is abandoned.
type Config struct {
	PollInterval      time.Duration `mapstructure:"poll_interval"`
	ReconcileInterval time.Duration `mapstructure:"reconcile_interval"`
	ReservationTTL    time.Duration `mapstructure:"reservation_ttl"`
	PageSize          int           `mapstructure:"page_size"`
}

// Relay dispatches outbox events to a publisher.
type Relay struct {
	store     Store
	publisher outbox.Publisher
	cfg       Config
	now       func() time.Time
	log       *slog.Logger
}

// New wires a relay.
func New(store Store, publisher outbox.Publisher, cfg Config, now func() time.Time, log *slog.Logger) *Relay {
	return &Relay{store, publisher, cfg, now, log}
}

// Run loops until ctx ends. Pass errors are logged and retried on the next tick.
func (r *Relay) Run(ctx context.Context) error {
	poll, reconcile := time.NewTicker(r.cfg.PollInterval), time.NewTicker(r.cfg.ReconcileInterval)
	defer poll.Stop()
	defer reconcile.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-poll.C:
			if err := r.DispatchSignals(ctx); err != nil && ctx.Err() == nil {
				r.log.WarnContext(ctx, "relay dispatch pass failed", "error", err)
			}
		case <-reconcile.C:
			if err := r.Reconcile(ctx); err != nil && ctx.Err() == nil {
				r.log.WarnContext(ctx, "relay reconciliation failed", "error", err)
			}
		}
	}
}

// DispatchSignals drains every signalled aggregate, then clears its signal.
// A publish that reached SQS but whose acknowledgement failed is published
// again later; consumers deduplicate by event ID.
func (r *Relay) DispatchSignals(ctx context.Context) error {
	return r.each(ctx, r.store.Signals, func(agg string) error {
		if err := r.store.Dispatch(ctx, agg, r.publisher); err != nil {
			return err
		}
		return r.store.ClearSignal(ctx, agg)
	})
}

// Reconcile drains every registered aggregate and retires entries that are
// terminal, or reservations never confirmed within ReservationTTL.
func (r *Relay) Reconcile(ctx context.Context) error {
	return r.each(ctx, r.store.Registered, func(agg string) error {
		if err := r.store.Dispatch(ctx, agg, r.publisher); err != nil {
			return err
		}
		status, created, err := r.store.Status(ctx, agg)
		if err != nil {
			return err
		}
		if status.Terminal() || (status == invoice.StatusPendingUpload && r.now().Sub(created) > r.cfg.ReservationTTL) {
			return r.store.Retire(ctx, agg)
		}
		return nil
	})
}

// each continues past a failing aggregate so one bad item cannot block the rest.
func (r *Relay) each(ctx context.Context, list func(context.Context, string, int) ([]string, string, error), fn func(string) error) error {
	var errs []error
	cursor := ""
	for {
		aggs, next, err := list(ctx, cursor, r.cfg.PageSize)
		if err != nil {
			return errors.Join(append(errs, err)...)
		}
		for _, agg := range aggs {
			if err := fn(agg); err != nil {
				errs = append(errs, err)
			}
		}
		if next == "" || ctx.Err() != nil {
			return errors.Join(errs...)
		}
		cursor = next
	}
}
