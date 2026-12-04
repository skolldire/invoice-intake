// Package memory is the provisional, in-process implementation of the
// persistence ports. It keeps the same atomicity the DynamoDB adapter will
// have once go-engine publishes durable creation and extra transaction rows:
// every method applies all of its writes under one lock or none of them.
//
// shortcut: state lives in process memory, so api, relay and worker must run in
// one process (INVOICE_INTAKE_ENV=local runs them together); switch to the DynamoDB adapter when go-engine ships
// durable.Create and extra rows for Stage/ApplyOnce.
package memory

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/internal/adapter/event"
	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

type state struct {
	body    []byte
	version int64
}

type idempotency struct {
	invoiceID   invoice.ID
	requestHash string
}

// Store implements port.InvoiceReservations, port.InvoiceStore, listing.Pager,
// the monthly totals read and the relay store.
type Store struct {
	mu       sync.Mutex
	states   map[string]state
	idem     map[string]idempotency
	registry map[string]time.Time
	outbox   map[string][]outbox.Event
	inbox    map[string][32]byte
	signals  map[string]bool
	listing  map[string]port.ListingRow // by aggregate; the month partition is in the row
	totals   map[string]invoice.MonthlyDelta
}

// New returns an empty store.
func New() *Store {
	return &Store{states: map[string]state{}, idem: map[string]idempotency{}, registry: map[string]time.Time{},
		outbox: map[string][]outbox.Event{}, inbox: map[string][32]byte{}, signals: map[string]bool{},
		listing: map[string]port.ListingRow{}, totals: map[string]invoice.MonthlyDelta{}}
}

// Reserve writes state, idempotency record and registry entry together.
func (s *Store) Reserve(_ context.Context, inv invoice.Invoice, idem port.Idempotency) (invoice.Invoice, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := string(inv.TenantID) + "|" + idem.KeyHash
	if prev, ok := s.idem[key]; ok {
		if prev.requestHash != idem.RequestHash {
			return invoice.Invoice{}, false, port.ErrIdempotencyConflict
		}
		stored, _, err := s.load(event.Aggregate(inv.TenantID, prev.invoiceID))
		return stored, true, err
	}
	agg := event.Aggregate(inv.TenantID, inv.ID)
	if _, exists := s.states[agg]; exists {
		return invoice.Invoice{}, false, port.ErrVersionConflict
	}
	body, err := json.Marshal(inv)
	if err != nil {
		return invoice.Invoice{}, false, err
	}
	s.states[agg] = state{body, 1}
	s.idem[key] = idempotency{inv.ID, idem.RequestHash}
	s.registry[agg] = inv.CreatedAt
	return inv, false, nil
}

// Load returns the state and its optimistic version.
func (s *Store) Load(_ context.Context, t invoice.TenantID, id invoice.ID) (invoice.Invoice, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.load(event.Aggregate(t, id))
}

func (s *Store) load(agg string) (invoice.Invoice, int64, error) {
	st, ok := s.states[agg]
	if !ok {
		return invoice.Invoice{}, 0, port.ErrNotFound
	}
	var inv invoice.Invoice
	err := json.Unmarshal(st.body, &inv)
	return inv, st.version, err
}

// StageQueued commits state, outbox event and rows. Monthly totals are refused here.
func (s *Store) StageQueued(_ context.Context, inv invoice.Invoice, expected int64, headers map[string]string, rows port.TxRows) error {
	if rows.Monthly != nil {
		return errors.New("memory: monthly totals change only with ApplyOnce")
	}
	ev, err := event.Queued(inv, headers)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	agg := event.Aggregate(inv.TenantID, inv.ID)
	if err := s.checkVersion(agg, expected); err != nil {
		return err
	}
	for _, pending := range s.outbox[agg] {
		if pending.ID == ev.ID {
			return port.ErrVersionConflict
		}
	}
	if err := s.put(agg, inv, expected); err != nil {
		return err
	}
	s.outbox[agg] = append(s.outbox[agg], ev)
	s.apply(agg, inv.TenantID, rows)
	return nil
}

// ApplyOnce commits state, inbox marker and rows, or reports a replay.
func (s *Store) ApplyOnce(_ context.Context, inv invoice.Invoice, expected int64, consumer, eventID string, payload []byte, rows port.TxRows) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	agg := event.Aggregate(inv.TenantID, inv.ID)
	key := agg + "|" + consumer + "|" + eventID
	digest := sha256.Sum256(payload)
	if prev, ok := s.inbox[key]; ok {
		if !bytes.Equal(prev[:], digest[:]) {
			return false, port.ErrEventConflict
		}
		return false, nil
	}
	if err := s.checkVersion(agg, expected); err != nil {
		return false, err
	}
	if err := s.put(agg, inv, expected); err != nil {
		return false, err
	}
	s.inbox[key] = digest
	s.apply(agg, inv.TenantID, rows)
	return true, nil
}

func (s *Store) checkVersion(agg string, expected int64) error {
	if st, ok := s.states[agg]; !ok || st.version != expected {
		return port.ErrVersionConflict
	}
	return nil
}

func (s *Store) put(agg string, inv invoice.Invoice, expected int64) error {
	body, err := json.Marshal(inv)
	if err != nil {
		return err
	}
	s.states[agg] = state{body, expected + 1}
	return nil
}

func (s *Store) apply(agg string, t invoice.TenantID, rows port.TxRows) {
	if rows.Listing.Sort != "" {
		s.listing[agg] = rows.Listing
	}
	if rows.Signal {
		s.signals[agg] = true
	}
	if d := rows.Monthly; d != nil {
		key := string(t) + "|" + string(d.Month) + "|" + d.Bucket()
		total := s.totals[key]
		total.Month, total.Outcome, total.Currency, total.Category = d.Month, d.Outcome, d.Currency, d.Category
		total.Count += d.Count
		total.Minor += d.Minor
		s.totals[key] = total
	}
}

// Page emulates a descending query of one month partition. The cursor is the
// last sort key returned, like DynamoDB's LastEvaluatedKey.
func (s *Store) Page(_ context.Context, t invoice.TenantID, month invoice.Month, cursor string, size int) ([]port.ListingRow, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prefix := event.Aggregate(t, "")
	var rows []port.ListingRow
	for agg, r := range s.listing {
		if strings.HasPrefix(agg, prefix) && r.Month == month && (cursor == "" || r.Sort < cursor) {
			rows = append(rows, r)
		}
	}
	slices.SortFunc(rows, func(a, b port.ListingRow) int { return cmp.Compare(b.Sort, a.Sort) })
	if len(rows) <= size {
		return rows, "", nil
	}
	return rows[:size], rows[size-1].Sort, nil
}

// MonthlyTotals returns the month's totals rows.
func (s *Store) MonthlyTotals(_ context.Context, t invoice.TenantID, month invoice.Month) ([]invoice.MonthlyDelta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prefix := string(t) + "|" + string(month) + "|"
	var out []invoice.MonthlyDelta
	for key, d := range s.totals {
		if strings.HasPrefix(key, prefix) {
			out = append(out, d)
		}
	}
	return out, nil
}

// Signals lists aggregates whose outbox should be dispatched promptly.
func (s *Store) Signals(_ context.Context, cursor string, limit int) ([]string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return page(s.signals, cursor, limit)
}

// ClearSignal removes a dispatch signal.
func (s *Store) ClearSignal(_ context.Context, agg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.signals, agg)
	return nil
}

// Registered lists every reserved aggregate not yet retired.
func (s *Store) Registered(_ context.Context, cursor string, limit int) ([]string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return page(s.registry, cursor, limit)
}

// Dispatch publishes pending events in order and removes each after its publish succeeds.
func (s *Store) Dispatch(ctx context.Context, agg string, publisher outbox.Publisher) error {
	for {
		s.mu.Lock()
		pending := s.outbox[agg]
		s.mu.Unlock()
		if len(pending) == 0 {
			return nil
		}
		if err := publisher.Publish(ctx, pending[0]); err != nil {
			return err
		}
		s.mu.Lock()
		if q := s.outbox[agg]; len(q) > 0 && q[0].ID == pending[0].ID {
			s.outbox[agg] = q[1:]
		}
		if len(s.outbox[agg]) == 0 {
			delete(s.outbox, agg)
		}
		s.mu.Unlock()
	}
}

// Status returns an aggregate's status and reservation time.
func (s *Store) Status(_ context.Context, agg string) (invoice.Status, time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inv, _, err := s.load(agg)
	return inv.Status, inv.CreatedAt, err
}

// Retire removes a registry entry once nothing remains to dispatch.
func (s *Store) Retire(_ context.Context, agg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.outbox[agg]) == 0 {
		delete(s.registry, agg)
	}
	return nil
}

// Ping reports the store as reachable.
func (s *Store) Ping(context.Context) error { return nil }

func page[V any](m map[string]V, cursor string, limit int) ([]string, string, error) {
	keys := slices.Sorted(func(yield func(string) bool) {
		for k := range m {
			if k > cursor && !yield(k) {
				return
			}
		}
	})
	if len(keys) <= limit {
		return keys, "", nil
	}
	return keys[:limit], keys[limit-1], nil
}
