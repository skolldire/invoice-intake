package usecase_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"sync"

	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/port"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/domain/document"
)

type objects struct {
	mu        sync.Mutex
	artifacts map[string]any
}

func newObjects() *objects {
	return &objects{artifacts: map[string]any{}}
}

func sum(b []byte) string { s := sha256.Sum256(b); return base64.StdEncoding.EncodeToString(s[:]) }

func (o *objects) PutArtifact(_ context.Context, key string, v any) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.artifacts[key] = v
	return nil
}

type extractor struct {
	mu       sync.Mutex
	ext      document.Extraction
	pending  int
	startErr error
	starts   int
	jobs     map[string]int
}

func (e *extractor) Start(_ context.Context, src port.ExtractionSource) (string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.starts++
	if e.startErr != nil {
		return "", e.startErr
	}
	if e.jobs == nil {
		e.jobs = map[string]int{}
	}
	id := "job-" + src.Token[:8]
	if _, ok := e.jobs[id]; !ok {
		e.jobs[id] = 0
	}
	return id, nil
}

func (e *extractor) Collect(_ context.Context, id string) (document.Extraction, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.jobs[id] < e.pending {
		e.jobs[id]++
		return document.Extraction{}, port.ErrExtractionPending
	}
	return e.ext, nil
}

type classifier struct {
	mu      sync.Mutex
	results []error
	calls   int
}

func (c *classifier) Classify(_ context.Context, in port.ClassificationInput) (document.Classification, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if len(c.results) > 0 {
		err := c.results[0]
		c.results = c.results[1:]
		if err != nil {
			return document.Classification{}, err
		}
	}
	return document.Classification{Category: document.CategorySoftware, VendorNormalized: "Northwind", PromptVersion: "test"}, nil
}
