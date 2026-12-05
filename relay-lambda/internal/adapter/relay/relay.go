package relay

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/relay-lambda/internal/adapter/dynamo"
)

type Store interface {
	Signals(ctx context.Context, cursor string, limit int) ([]string, string, error)
	ClearSignal(ctx context.Context, aggregate string) error
	Registered(ctx context.Context, cursor string, limit int) ([]string, string, error)
	Dispatch(ctx context.Context, aggregate string, publisher outbox.Publisher) error
	Status(ctx context.Context, aggregate string) (dynamo.Status, time.Time, error)
	Retire(ctx context.Context, aggregate string, status dynamo.Status) error
}

type Config struct {
	PollInterval      time.Duration `mapstructure:"poll_interval"`
	ReconcileInterval time.Duration `mapstructure:"reconcile_interval"`
	ReservationTTL    time.Duration `mapstructure:"reservation_ttl"`
	PageSize          int           `mapstructure:"page_size"`
}

type Relay struct {
	store     Store
	publisher outbox.Publisher
	cfg       Config
	now       func() time.Time
	log       *slog.Logger
}

func New(store Store, publisher outbox.Publisher, cfg Config, now func() time.Time, log *slog.Logger) *Relay {
	return &Relay{store, publisher, cfg, now, log}
}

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

// Tick makes one dispatch and reconciliation pass for a scheduled invocation.
func (r *Relay) Tick(ctx context.Context) error {
	dispatchErr := r.DispatchSignals(ctx)
	reconcileErr := r.Reconcile(ctx)
	return errors.Join(dispatchErr, reconcileErr, ctx.Err())
}

func (r *Relay) DispatchSignals(ctx context.Context) error {
	return r.forEachAggregate(ctx, r.store.Signals, func(agg string) error {
		if err := r.store.Dispatch(ctx, agg, r.publisher); err != nil {
			return err
		}
		return r.store.ClearSignal(ctx, agg)
	})
}

func (r *Relay) Reconcile(ctx context.Context) error {
	return r.forEachAggregate(ctx, r.store.Registered, func(agg string) error {
		if err := r.store.Dispatch(ctx, agg, r.publisher); err != nil {
			return err
		}
		status, created, err := r.store.Status(ctx, agg)
		if err != nil {
			return err
		}
		if r.canRetire(status, created) {
			return r.store.Retire(ctx, agg, status)
		}
		return nil
	})
}

func (r *Relay) canRetire(status dynamo.Status, reservedAt time.Time) bool {
	abandoned := status == dynamo.PendingUpload && r.now().Sub(reservedAt) > r.cfg.ReservationTTL
	return status.Terminal() || abandoned
}

func (r *Relay) forEachAggregate(ctx context.Context, list func(context.Context, string, int) ([]string, string, error), fn func(string) error) error {
	var errs []error
	cursor := ""
	for {
		aggs, next, err := list(ctx, cursor, r.cfg.PageSize)
		if err != nil {
			return errors.Join(append(errs, err)...)
		}
		for _, agg := range aggs {
			if err := ctx.Err(); err != nil {
				return errors.Join(append(errs, err)...)
			}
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
