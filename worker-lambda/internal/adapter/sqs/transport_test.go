package sqs_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/skolldire/go-engine/aws/lambdaevents"
	"github.com/skolldire/go-engine/aws/lambdaevents/lambdatest"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/event"
	llmadapter "github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/llm"
	sqsadapter "github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/sqs"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/textract"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/port"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/usecase"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/domain/document"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/testfixture/memory"
)

var now = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

type objects struct{}

func (objects) Head(context.Context, string, string, int64) ([]byte, error) {
	return []byte("%PDF- invoice"), nil
}
func (objects) PutArtifact(context.Context, string, any) error { return nil }

type side struct {
	store   *memory.Store
	handler sqsadapter.Handler
	msg     event.DocumentQueued
}

func newSide(t *testing.T) side {
	t.Helper()
	store := memory.New()
	inv, err := document.New("acme", "abcdef0123456789", document.KindInvoice, document.Upload{Key: "tenants/acme/invoices/abcdef0123456789/document", MIME: "application/pdf", Size: 13, SHA256: "x"}, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := inv.Queue("v1", "e", "invoice.queued.fixture", now); err != nil {
		t.Fatal(err)
	}
	if err := store.SeedQueued(inv); err != nil {
		t.Fatal(err)
	}
	ext := textract.New(&textract.FakeAPI{PendingPolls: 1, Read: func(ctx context.Context, k, v string) ([]byte, error) { return objects{}.Head(ctx, k, v, 0) }}, textract.Config{PageSize: 10})
	cls := llmadapter.New(llmadapter.RulesProvider{}, llmadapter.Config{Timeout: time.Second, MaxTokens: 128})
	uc := usecase.NewProcessDocument(store, objects{}, ext, cls, usecase.ProcessConfig{MaxAttempts: 5, MaxExtraction: time.Hour}, func() time.Time { return now })
	msg := event.DocumentQueued{EventID: inv.EventID, TenantID: "acme", InvoiceID: string(inv.ID), Kind: "invoice", VersionID: "v1"}
	return side{store, sqsadapter.NewHandler(uc), msg}
}

func (s side) state(t *testing.T) (document.ExpenseDocument, int64) {
	inv, v, err := s.store.Load(context.Background(), "acme", "abcdef0123456789")
	if err != nil {
		t.Fatal(err)
	}
	return inv, v
}

func TestLambdaRetriesOnlyPendingDeliveries(t *testing.T) {
	ctx := t.Context()
	const arn = "arn:aws:sqs:us-east-1:000000000000:invoice-intake"
	worker := newSide(t)
	var deadLetters []string
	lopts := lambdaevents.SQSOptions{Config: lambdaevents.DefaultConfig()}
	lopts.Dependencies.DeadLetter = func(_ context.Context, d lambdaevents.Delivery) error {
		deadLetters = append(deadLetters, d.Reason)
		return nil
	}
	fn := lambdaevents.SQS(worker.handler.Handle, lopts)
	batch, err := lambdatest.SQS(arn, worker.msg, event.DocumentQueued{EventID: "e", TenantID: "acme", InvoiceID: "doesnotexist", Kind: "invoice", VersionID: "v"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := fn(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	if failed := lambdatest.FailedIDs(res); !slices.Equal(failed, []string{"1"}) {
		t.Fatalf("pending extraction must be retried, invalid input dead-lettered; failed %v", failed)
	}
	retry, _ := lambdatest.SQS(arn, worker.msg, worker.msg)
	if res, err = fn(ctx, retry); err != nil || len(lambdatest.FailedIDs(res)) != 0 {
		t.Fatalf("redelivery: %v %v", lambdatest.FailedIDs(res), err)
	}

	inv, version := worker.state(t)
	if inv.Status != document.StatusProcessed || version != 4 {
		t.Fatalf("unexpected state after duplicate delivery: %s v%d", inv.Status, version)
	}
	if !slices.Equal(deadLetters, []string{"permanent_failure"}) {
		t.Fatalf("dead-letter reasons: %v", deadLetters)
	}
}

func TestClassifyIsTransportIndependent(t *testing.T) {
	for _, err := range []error{port.ErrNotFound, port.ErrEventConflict, document.ErrInvalid} {
		if !queue.IsPermanent(sqsadapter.Classify(err)) {
			t.Errorf("%v should be permanent", err)
		}
	}
	for _, err := range []error{port.ErrExtractionPending, &port.ThrottledError{}, context.DeadlineExceeded, port.ErrVersionConflict} {
		if queue.IsPermanent(sqsadapter.Classify(err)) {
			t.Errorf("%v should be retryable", err)
		}
	}
}
