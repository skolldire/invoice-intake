package usecase_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"sync"
	"time"

	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
)

type objects struct {
	mu          sync.Mutex
	data        map[string][]byte
	version     map[string]int
	unversioned bool
}

func newObjects() *objects {
	return &objects{data: map[string][]byte{}, version: map[string]int{}}
}

func sum(b []byte) string { s := sha256.Sum256(b); return base64.StdEncoding.EncodeToString(s[:]) }

func (o *objects) upload(key string, b []byte) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.data[key] = b
	o.version[key]++
}

func (o *objects) PresignUpload(_ context.Context, key string, size int64, sha, _ string, ttl time.Duration) (port.PresignedUpload, error) {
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
