package sqs_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/skolldire/go-engine/aws/lambdaevents"
	"github.com/skolldire/go-engine/aws/lambdaevents/lambdatest"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/invoice-intake/internal/adapter/event"
	llmadapter "github.com/skolldire/invoice-intake/internal/adapter/llm"
	"github.com/skolldire/invoice-intake/internal/adapter/memory"
	sqsadapter "github.com/skolldire/invoice-intake/internal/adapter/sqs"
	"github.com/skolldire/invoice-intake/internal/adapter/textract"
	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/application/usecase"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
	"github.com/skolldire/invoice-intake/internal/testenv"
)

var now = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

type objects struct{}

func (objects) PresignUpload(context.Context, string, int64, string, time.Duration) (port.PresignedUpload, error) {
	return port.PresignedUpload{}, nil
}
func (objects) Confirm(context.Context, string, int64, string) (port.ConfirmedObject, error) {
	return port.ConfirmedObject{VersionID: "v1"}, nil
}
func (objects) Head(context.Context, string, string, int64) ([]byte, error) {
	return []byte("%PDF- invoice"), nil
}
func (objects) PutArtifact(context.Context, string, any) error { return nil }

// side is one transport's world: its own store and the same use case wiring.
type side struct {
	store   *memory.Store
	handler sqsadapter.Handler
	msg     event.InvoiceQueued
}

func newSide(t *testing.T) side {
	t.Helper()
	ctx := context.Background()
	store := memory.New()
	inv, err := invoice.New("acme", "abcdef0123456789", invoice.KindInvoice, invoice.Upload{Key: "tenants/acme/invoices/abcdef0123456789/document", MIME: "application/pdf", Size: 13, SHA256: "x"}, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Reserve(ctx, inv, port.Idempotency{KeyHash: "k", RequestHash: "r"}); err != nil {
		t.Fatal(err)
	}
	if err := inv.Queue("v1", "e", usecase.QueuedEventID(inv.TenantID, inv.ID), now); err != nil {
		t.Fatal(err)
	}
	if err := store.StageQueued(ctx, inv, 1, nil, port.TxRows{Listing: usecase.ListingFor(inv), Signal: true}); err != nil {
		t.Fatal(err)
	}
	ext := textract.New(&textract.FakeAPI{PendingPolls: 1, Read: func(ctx context.Context, k, v string) ([]byte, error) { return objects{}.Head(ctx, k, v, 0) }}, textract.Config{PageSize: 10})
	cls := llmadapter.New(llmadapter.RulesProvider{}, llmadapter.Config{Timeout: time.Second, MaxTokens: 128})
	uc := usecase.NewProcessInvoice(store, objects{}, ext, cls, usecase.ProcessConfig{MaxAttempts: 5, MaxExtraction: time.Hour}, func() time.Time { return now })
	msg := event.InvoiceQueued{EventID: inv.EventID, TenantID: "acme", InvoiceID: string(inv.ID), Kind: "invoice", VersionID: "v1"}
	return side{store, sqsadapter.NewHandler(uc), msg}
}

func (s side) state(t *testing.T) (invoice.Invoice, int64) {
	inv, v, err := s.store.Load(context.Background(), "acme", "abcdef0123456789")
	if err != nil {
		t.Fatal(err)
	}
	return inv, v
}

type deadLetters struct {
	mu      sync.Mutex
	reasons []string
}

func (d *deadLetters) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.reasons)
}

func (d *deadLetters) add(reason string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reasons = append(d.reasons, reason)
}

// TestPollingAndLambdaShareHandlerSemantics processes the same message through
// SQS polling on the AWS Emulator and through a Lambda SQS event, and checks the
// same domain result, the same inbox deduplication and the same error classes.
func TestPollingAndLambdaShareHandlerSemantics(t *testing.T) {
	session := testenv.Session(t)
	ctx := t.Context()
	name := testenv.Name(t, "q")
	arn := testenv.Queue(t, session, name)
	client, err := queue.New(session, queue.Config{Name: name, MaxMessageBytes: 262144}, queue.Dependencies{})
	if err != nil {
		t.Fatal(err)
	}
	polling, lambda := newSide(t), newSide(t)
	pollDead, lambdaDead := &deadLetters{}, &deadLetters{}

	// Polling: the first delivery sees IN_PROGRESS and is redelivered after the retry delay.
	body, _ := json.Marshal(polling.msg)
	if _, err := client.Send(ctx, body, map[string]string{"event_id": polling.msg.EventID}); err != nil {
		t.Fatal(err)
	}
	invalid, _ := json.Marshal(event.InvoiceQueued{EventID: "e", TenantID: "acme", InvoiceID: "doesnotexist", Kind: "invoice", VersionID: "v"})
	if _, err := client.Send(ctx, invalid, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Send(ctx, body, nil); err != nil { // duplicate delivery of the same event
		t.Fatal(err)
	}
	var pollErrs []error
	var mu sync.Mutex
	opts := queue.DefaultConsumeOptions()
	opts.Poll, opts.Visibility, opts.MessageTimeout, opts.RetryBase, opts.RetryMax = time.Second, 5*time.Second, 10*time.Second, time.Second, time.Second
	opts.OnHandlerError = func(err error) { mu.Lock(); pollErrs = append(pollErrs, err); mu.Unlock() }
	opts.DeadLetter = func(_ context.Context, d queue.DeadLetterDelivery) error { pollDead.add(d.Reason); return nil }
	consumeCtx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	go func() {
		for consumeCtx.Err() == nil {
			if inv, _, _ := polling.store.Load(ctx, "acme", "abcdef0123456789"); inv.Status.Terminal() && pollDead.count() == 1 {
				time.Sleep(3 * time.Second) // let the duplicate arrive
				stop()
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()
	_ = queue.ConsumeJSON(consumeCtx, client, polling.handler.Handle, opts)

	// Lambda: same messages as one batch, then redelivery of the pending record.
	lopts := lambdaevents.SQSOptions{Config: lambdaevents.DefaultConfig()}
	lopts.Dependencies.DeadLetter = func(_ context.Context, d lambdaevents.Delivery) error { lambdaDead.add(d.Reason); return nil }
	fn := lambdaevents.SQS(lambda.handler.Handle, lopts)
	batch, err := lambdatest.SQS(arn, lambda.msg, event.InvoiceQueued{EventID: "e", TenantID: "acme", InvoiceID: "doesnotexist", Kind: "invoice", VersionID: "v"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := fn(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	if failed := lambdatest.FailedIDs(res); !reflect.DeepEqual(failed, []string{"1"}) {
		t.Fatalf("pending extraction must be retried, invalid input dead-lettered; failed %v", failed)
	}
	retry, _ := lambdatest.SQS(arn, lambda.msg, lambda.msg)
	if res, err = fn(ctx, retry); err != nil || len(lambdatest.FailedIDs(res)) != 0 {
		t.Fatalf("redelivery: %v %v", lambdatest.FailedIDs(res), err)
	}

	pInv, pVer := polling.state(t)
	lInv, lVer := lambda.state(t)
	if pInv.Status != invoice.StatusProcessed || !reflect.DeepEqual(pInv, lInv) || pVer != lVer {
		t.Fatalf("different domain results:\npolling %+v (v%d)\nlambda  %+v (v%d)", pInv, pVer, lInv, lVer)
	}
	if !reflect.DeepEqual(pollDead.reasons, lambdaDead.reasons) || len(pollDead.reasons) != 1 {
		t.Fatalf("dead letters differ: polling %v lambda %v", pollDead.reasons, lambdaDead.reasons)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, err := range pollErrs {
		if !errors.Is(err, port.ErrExtractionPending) && !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected polling error %v", err)
		}
	}
	if pVer != 4 { // reserve, queue, start, process; duplicates add no version
		t.Fatalf("duplicate deliveries changed state: version %d", pVer)
	}
}

// TestClassifyIsTransportIndependent pins which errors are permanent.
func TestClassifyIsTransportIndependent(t *testing.T) {
	for _, err := range []error{port.ErrNotFound, port.ErrEventConflict, invoice.ErrInvalid} {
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
