package dynamo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/durable"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/event"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/port"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/domain/document"
)

type Store struct{ durable *durable.Client }

func New(records *table.Client[durable.Record]) (*Store, error) {
	d, err := durable.New(records)
	if err != nil {
		return nil, err
	}
	return &Store{durable: d}, nil
}

func tenantKey(tenant document.TenantID) string { return "TENANT#" + string(tenant) }

func (s *Store) Load(ctx context.Context, t document.TenantID, id document.ID) (document.ExpenseDocument, int64, error) {
	return s.load(ctx, event.Aggregate(t, id))
}

func (s *Store) load(ctx context.Context, agg string) (document.ExpenseDocument, int64, error) {
	body, version, err := s.durable.State(ctx, agg)
	if errors.Is(err, core.ErrNotFound) {
		return document.ExpenseDocument{}, 0, port.ErrNotFound
	}
	if err != nil {
		return document.ExpenseDocument{}, 0, err
	}
	var inv document.ExpenseDocument
	err = json.Unmarshal(body, &inv)
	return inv, version, err
}

func (s *Store) ApplyOnce(ctx context.Context, inv document.ExpenseDocument, expected int64, consumer, eventID string, payload []byte, rows port.TxRows) (bool, error) {
	body, err := json.Marshal(inv)
	if err != nil {
		return false, err
	}
	actions, err := projectionActions(inv.TenantID, rows)
	if err != nil {
		return false, err
	}
	applied, err := s.durable.ApplyOnceWithOptions(ctx, event.Aggregate(inv.TenantID, inv.ID), consumer, eventID, payload, body, expected,
		durable.WriteOptions{Additional: actions})
	return applied, mapErr(err)
}

func projectionActions(tenant document.TenantID, rows port.TxRows) ([]table.Action, error) {
	var actions []table.Action
	pk := tenantKey(tenant)
	if row := rows.Listing; row.Summary.ID != "" {
		body, err := json.Marshal(row.Summary)
		if err != nil {
			return nil, err
		}
		actions = append(actions, table.Action{Key: table.Key{PK: pk, SK: "INVOICE#" + string(row.Summary.ID)},
			Put: map[string]any{"Body": body, "GSI1PK": pk + "#MONTH#" + string(row.Month), "GSI1SK": row.Sort}})
	}
	if d := rows.Monthly; d != nil {
		descriptor := *d
		descriptor.Count, descriptor.Minor = 0, 0
		body, err := json.Marshal(descriptor)
		if err != nil {
			return nil, err
		}
		actions = append(actions, table.Action{Key: table.Key{PK: pk, SK: "TOTALS#" + string(d.Month) + "#" + d.Bucket()},
			Update: map[string]any{"Body": body}, Add: map[string]int64{"Count": d.Count, "Minor": d.Minor}})
	}
	return actions, nil
}

func mapErr(err error) error {
	switch {
	case errors.Is(err, durable.ErrEventConflict):
		return fmt.Errorf("%w: %w", port.ErrEventConflict, err)
	case errors.Is(err, table.ErrConditionFailed):
		return fmt.Errorf("%w: %w", port.ErrVersionConflict, err)
	}
	return err
}
