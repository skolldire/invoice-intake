package textract

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/skolldire/go-engine/aws/textract"
)

//go:embed fixtures/*.json
var fixtures embed.FS

// Fixture loads an embedded expense fixture ("invoice" or "receipt").
func Fixture(name string) ([]textract.Invoice, error) {
	raw, err := fixtures.ReadFile("fixtures/" + name + ".json")
	if err != nil {
		return nil, err
	}
	var docs []textract.Invoice
	return docs, json.Unmarshal(raw, &docs)
}

// FakeAPI stands in for asynchronous Textract locally; the AWS Emulator
// answers 501 to StartExpenseAnalysis. Like the service, the same client token
// returns the same job ID. Each job reports IN_PROGRESS for PendingPolls polls,
// then returns its fixture over two pages so pagination is exercised.
type FakeAPI struct {
	// Read returns the first bytes of an object version; documents that contain
	// "receipt" get the receipt fixture, others the invoice fixture.
	Read         func(ctx context.Context, key, versionID string) ([]byte, error)
	PendingPolls int

	mu   sync.Mutex
	jobs map[string]*fakeJob
}

type fakeJob struct {
	docs  []textract.Invoice
	polls int
}

// StartExpenseAnalysis creates or returns the job for a client token.
func (f *FakeAPI) StartExpenseAnalysis(ctx context.Context, src textract.ExpenseSource) (string, error) {
	id := "fake-" + src.ClientToken
	f.mu.Lock()
	_, ok := f.jobs[id]
	f.mu.Unlock()
	if ok {
		return id, nil
	}
	head, err := f.Read(ctx, src.Key, src.VersionID)
	if err != nil {
		return "", err
	}
	name := "invoice"
	if bytes.Contains(bytes.ToLower(head), []byte("receipt")) {
		name = "receipt"
	}
	docs, err := Fixture(name)
	if err != nil {
		return "", err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.jobs == nil {
		f.jobs = map[string]*fakeJob{}
	}
	if _, ok := f.jobs[id]; !ok {
		f.jobs[id] = &fakeJob{docs: docs}
	}
	return id, nil
}

// GetExpenseAnalysis reports progress, then pages: cursor "" holds the summary
// and the first half of the items, cursor "2" the rest.
func (f *FakeAPI) GetExpenseAnalysis(_ context.Context, id, cursor string, _ int32) (textract.ExpensePage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	job, ok := f.jobs[id]
	if !ok {
		return textract.ExpensePage{}, fmt.Errorf("fake textract: unknown job")
	}
	if job.polls < f.PendingPolls {
		job.polls++
		return textract.ExpensePage{Status: textract.InProgress}, nil
	}
	doc := job.docs[0]
	half := len(doc.Items) / 2
	if cursor == "" {
		doc.Items = doc.Items[:half]
		return textract.ExpensePage{Status: textract.Succeeded, Invoices: []textract.Invoice{doc}, Next: "2", DocumentPages: 1}, nil
	}
	rest := textract.Invoice{Index: doc.Index, Items: doc.Items[half:]}
	return textract.ExpensePage{Status: textract.Succeeded, Invoices: []textract.Invoice{rest}, DocumentPages: 1}, nil
}
