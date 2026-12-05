package relay

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/relay-lambda/internal/adapter/dynamo"
)

type fixture struct {
	signals, registry []string
	statuses          map[string]dynamo.Status
	pending           map[string]bool
	retired           []string
}

func (f *fixture) Signals(context.Context, string, int) ([]string, string, error) {
	return f.signals, "", nil
}
func (f *fixture) Registered(context.Context, string, int) ([]string, string, error) {
	return f.registry, "", nil
}
func (f *fixture) ClearSignal(_ context.Context, id string) error {
	f.signals = slices.DeleteFunc(f.signals, func(value string) bool { return value == id })
	return nil
}
func (f *fixture) Dispatch(ctx context.Context, id string, p outbox.Publisher) error {
	if !f.pending[id] {
		return nil
	}
	if err := p.Publish(ctx, outbox.Event{ID: id}); err != nil {
		return err
	}
	f.pending[id] = false
	return nil
}
func (f *fixture) Status(_ context.Context, id string) (dynamo.Status, time.Time, error) {
	return f.statuses[id], time.Unix(0, 0), nil
}
func (f *fixture) Retire(_ context.Context, id string, _ dynamo.Status) error {
	f.retired = append(f.retired, id)
	return nil
}

func TestScheduledTickRecoversLostSignals(t *testing.T) {
	f := &fixture{
		signals: []string{"signaled"}, registry: []string{"lost", "expired", "done"},
		pending:  map[string]bool{"signaled": true, "lost": true},
		statuses: map[string]dynamo.Status{"lost": "queued", "expired": dynamo.PendingUpload, "done": "processed"},
	}
	var published []string
	p := outbox.PublisherFunc(func(_ context.Context, e outbox.Event) error {
		published = append(published, e.ID)
		return nil
	})
	r := New(f, p, Config{PageSize: 1, ReservationTTL: time.Hour}, time.Now, nil)
	for range 2 {
		if err := r.Tick(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(published, []string{"signaled", "lost"}) {
		t.Fatalf("published %v", published)
	}
	if !slices.Contains(f.retired, "expired") || !slices.Contains(f.retired, "done") || slices.Contains(f.retired, "lost") {
		t.Fatalf("retired %v", f.retired)
	}
}

func TestDispatchFailureKeepsSignal(t *testing.T) {
	f := &fixture{signals: []string{"signaled"}, pending: map[string]bool{"signaled": true}}
	p := outbox.PublisherFunc(func(context.Context, outbox.Event) error { return errors.New("queue offline") })
	r := New(f, p, Config{PageSize: 1}, time.Now, nil)
	if err := r.DispatchSignals(t.Context()); err == nil || len(f.signals) != 1 || !f.pending["signaled"] {
		t.Fatalf("dispatch error %v, fixture %+v", err, f)
	}
}
