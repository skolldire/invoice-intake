package usecase_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"sync"
	"time"

	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

// objects is an in-memory versioned bucket.
type objects struct {
	mu          sync.Mutex
	data        map[string][]byte
	version     map[string]int
	unversioned bool
	artifacts   map[string]any
}

func newObjects() *objects {
	return &objects{data: map[string][]byte{}, version: map[string]int{}, artifacts: map[string]any{}}
}

func sum(b []byte) string { s := sha256.Sum256(b); return base64.StdEncoding.EncodeToString(s[:]) }

func (o *objects) upload(key string, b []byte) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.data[key] = b
	o.version[key]++
}

func (o *objects) PresignUpload(_ context.Context, key string, size int64, sha string, ttl time.Duration) (port.PresignedUpload, error) {
	return port.PresignedUpload{URL: "https://bucket.test/" + key, Method: "PUT", Headers: map[string][]string{"X-Amz-Checksum-Sha256": {sha}}}, nil
}

func (o *objects) Confirm(_ context.Context, key string, size int64, sha string) (port.ConfirmedObject, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	b, ok := o.data[key]
	switch {
	case !ok:
		return port.ConfirmedObject{}, port.ErrUploadMissing
	case int64(len(b)) != size || sum(b) != sha:
		return port.ConfirmedObject{}, port.ErrUploadMismatch
	case o.unversioned:
		return port.ConfirmedObject{ETag: "e"}, nil
	}
	return port.ConfirmedObject{VersionID: fmt.Sprint("v", o.version[key]), ETag: "e"}, nil
}

func (o *objects) Head(_ context.Context, key, _ string, n int64) ([]byte, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	b := o.data[key]
	return b[:min(int64(len(b)), n)], nil
}

func (o *objects) PutArtifact(_ context.Context, key string, v any) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.artifacts[key] = v
	return nil
}

// extractor returns ext after pending polls; the same token returns the same job.
type extractor struct {
	mu       sync.Mutex
	ext      invoice.Extraction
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

func (e *extractor) Collect(_ context.Context, id string) (invoice.Extraction, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.jobs[id] < e.pending {
		e.jobs[id]++
		return invoice.Extraction{}, port.ErrExtractionPending
	}
	return e.ext, nil
}

// classifier replays scripted results.
type classifier struct {
	mu      sync.Mutex
	results []error
	calls   int
}

func (c *classifier) Classify(_ context.Context, in port.ClassificationInput) (invoice.Classification, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if len(c.results) > 0 {
		err := c.results[0]
		c.results = c.results[1:]
		if err != nil {
			return invoice.Classification{}, err
		}
	}
	return invoice.Classification{Category: invoice.CategorySoftware, VendorNormalized: "Northwind", PromptVersion: "test"}, nil
}
