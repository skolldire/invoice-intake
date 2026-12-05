package memory

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"sync"

	"github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/event"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/port"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/domain/document"
)

type state struct {
	body    []byte
	version int64
}

type Store struct {
	mu     sync.Mutex
	states map[string]state
	inbox  map[string][32]byte
	totals map[string]document.MonthlyDelta
}

func New() *Store {
	return &Store{
		states: make(map[string]state),
		inbox:  make(map[string][32]byte),
		totals: make(map[string]document.MonthlyDelta),
	}
}

// SeedQueued starts the fixture at the version written by upload confirmation.
func (s *Store) SeedQueued(inv document.ExpenseDocument) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.put(event.Aggregate(inv.TenantID, inv.ID), inv, 1)
}

func (s *Store) Load(_ context.Context, t document.TenantID, id document.ID) (document.ExpenseDocument, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.load(event.Aggregate(t, id))
}

func (s *Store) load(agg string) (document.ExpenseDocument, int64, error) {
	st, ok := s.states[agg]
	if !ok {
		return document.ExpenseDocument{}, 0, port.ErrNotFound
	}
	var inv document.ExpenseDocument
	err := json.Unmarshal(st.body, &inv)
	return inv, st.version, err
}

func (s *Store) ApplyOnce(_ context.Context, inv document.ExpenseDocument, expected int64, consumer, eventID string, payload []byte, rows port.TxRows) (bool, error) {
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
	s.apply(inv.TenantID, rows)
	return true, nil
}

func (s *Store) checkVersion(agg string, expected int64) error {
	if st, ok := s.states[agg]; !ok || st.version != expected {
		return port.ErrVersionConflict
	}
	return nil
}

func (s *Store) put(agg string, inv document.ExpenseDocument, expected int64) error {
	body, err := json.Marshal(inv)
	if err != nil {
		return err
	}
	s.states[agg] = state{body, expected + 1}
	return nil
}

func (s *Store) apply(t document.TenantID, rows port.TxRows) {
	if d := rows.Monthly; d != nil {
		key := string(t) + "|" + string(d.Month) + "|" + d.Bucket()
		total := s.totals[key]
		total.Month, total.Outcome, total.Currency, total.Category = d.Month, d.Outcome, d.Currency, d.Category
		total.Count += d.Count
		total.Minor += d.Minor
		s.totals[key] = total
	}
}

func (s *Store) MonthlyTotals(_ context.Context, t document.TenantID, month document.Month) ([]document.MonthlyDelta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prefix := string(t) + "|" + string(month) + "|"
	var out []document.MonthlyDelta
	for key, d := range s.totals {
		if strings.HasPrefix(key, prefix) {
			out = append(out, d)
		}
	}
	return out, nil
}
