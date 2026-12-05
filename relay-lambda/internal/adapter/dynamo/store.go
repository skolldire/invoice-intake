package dynamo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/skolldire/go-engine/aws/durable"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/go-engine/outbox"
)

const Shards = 8

type Store struct {
	records *table.Client[durable.Record]
	durable *durable.Client
}

func New(records *table.Client[durable.Record]) (*Store, error) {
	client, err := durable.New(records)
	if err != nil {
		return nil, err
	}
	return &Store{records, client}, nil
}

type Status string

const PendingUpload Status = "pending_upload"

func (s Status) Terminal() bool { return s == "failed" || s == "processed" }
func locatorKey(prefix, aggregate string) table.Key {
	return table.Key{PK: prefix + shard(aggregate), SK: aggregate}
}

func shard(agg string) string {
	h := fnv.New32a()
	h.Write([]byte(agg))
	return fmt.Sprint(h.Sum32() % Shards)
}

func (s *Store) Signals(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	return s.scan(ctx, "DISPATCH#", cursor, limit)
}

func (s *Store) Registered(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	return s.scan(ctx, "REGISTRY#", cursor, limit)
}

func (s *Store) scan(ctx context.Context, prefix, raw string, limit int) ([]string, string, error) {
	var c shardCursor
	if raw != "" && json.Unmarshal([]byte(raw), &c) != nil {
		return nil, "", errors.New("invalid relay cursor")
	}
	page, err := s.records.QueryPage(ctx, fmt.Sprint(prefix, c.Shard), table.PageOptions{Cursor: c.Inner, QueryOptions: table.QueryOptions{PageSize: limit}})
	if err != nil {
		return nil, "", err
	}
	aggs := make([]string, 0, len(page.Items))
	for _, row := range page.Items {
		aggs = append(aggs, row.SK)
	}
	switch {
	case page.Next != "":
		c.Inner = page.Next
	case c.Shard+1 < Shards:
		c = shardCursor{Shard: c.Shard + 1}
	default:
		return aggs, "", nil
	}
	next, _ := json.Marshal(c)
	return aggs, string(next), nil
}

func (s *Store) ClearSignal(ctx context.Context, agg string) error {
	return s.records.Delete(ctx, locatorKey("DISPATCH#", agg))
}

func (s *Store) Dispatch(ctx context.Context, agg string, publisher outbox.Publisher) error {
	cursor := ""
	for {
		next, err := s.durable.DispatchPage(ctx, agg, cursor, 25, publisher)
		if err != nil || next == "" {
			return err
		}
		cursor = next
	}
}

func (s *Store) Retire(ctx context.Context, agg string, status Status) error {
	key := locatorKey("REGISTRY#", agg)
	if status != PendingUpload {
		return s.records.Transact(ctx, "", table.Action{Key: key, Delete: true}, table.Action{Key: locatorKey("DISPATCH#", agg), Delete: true})
	}
	// Confirmation refreshes this locator in the outbox transaction.
	err := s.records.Transact(ctx, "", table.Action{Key: key, Delete: true, Condition: table.Condition{Attribute: "Version", Equals: int64(1)}})
	var conflict *table.TransactionError
	if errors.As(err, &conflict) {
		return nil
	}
	return err
}

type shardCursor struct {
	Shard int    `json:"s"`
	Inner string `json:"c,omitempty"`
}

func (s *Store) Status(ctx context.Context, agg string) (Status, time.Time, error) {
	body, _, err := s.durable.State(ctx, agg)
	if err != nil {
		return "", time.Time{}, err
	}
	var state struct {
		Status    Status    `json:"status"`
		CreatedAt time.Time `json:"created_at"`
	}
	err = json.Unmarshal(body, &state)
	return state.Status, state.CreatedAt, err
}
