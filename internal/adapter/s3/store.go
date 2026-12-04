// Package s3 implements port.ObjectStore with aws/storage.
package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/storage"
	"github.com/skolldire/invoice-intake/internal/application/port"
)

// Store keeps uploads and artifacts in one versioned bucket.
type Store struct {
	client *storage.Client
	bucket string
	now    func() time.Time
}

// New wires the store.
func New(client *storage.Client, bucket string, now func() time.Time) *Store {
	return &Store{client, bucket, now}
}

// PresignUpload signs a PUT bound to the declared size and SHA-256.
func (s *Store) PresignUpload(ctx context.Context, key string, size int64, sha256 string, ttl time.Duration) (port.PresignedUpload, error) {
	up, err := s.client.PresignUpload(ctx, key, storage.UploadSpec{Size: size, SHA256: sha256}, ttl)
	if err != nil {
		return port.PresignedUpload{}, err
	}
	return port.PresignedUpload{URL: up.URL, Method: "PUT", Headers: up.Headers, ExpiresAt: s.now().Add(ttl).UTC()}, nil
}

// Confirm checks size and full-object SHA-256 and returns the stored version.
func (s *Store) Confirm(ctx context.Context, key string, size int64, sha256 string) (port.ConfirmedObject, error) {
	c, err := s.client.ConfirmUpload(ctx, key, storage.UploadSpec{Size: size, SHA256: sha256})
	switch {
	case errors.Is(err, core.ErrNotFound):
		return port.ConfirmedObject{}, port.ErrUploadMissing
	case errors.Is(err, storage.ErrUploadSizeMismatch), errors.Is(err, storage.ErrUploadChecksumMismatch), errors.Is(err, storage.ErrUploadChecksumUnavailable):
		return port.ConfirmedObject{}, fmt.Errorf("%w: %w", port.ErrUploadMismatch, err)
	case err != nil:
		return port.ConfirmedObject{}, err
	}
	return port.ConfirmedObject{VersionID: c.VersionID, ETag: c.ETag}, nil
}

// Head reads the first n bytes of an exact version.
func (s *Store) Head(ctx context.Context, key, versionID string, n int64) ([]byte, error) {
	end := n - 1
	d, err := s.client.OpenWithOptions(ctx, key, storage.OpenOptions{VersionID: versionID, Range: &storage.ByteRange{Start: 0, End: &end}})
	if errors.Is(err, storage.ErrRangeNotSatisfiable) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer d.Body.Close()
	return io.ReadAll(io.LimitReader(d.Body, n))
}

// PutArtifact stores a JSON artifact.
func (s *Store) PutArtifact(ctx context.Context, key string, v any) error {
	return storage.PutJSON(ctx, s.client, key, v)
}

// CheckVersioning fails unless bucket versioning is enabled. aws/storage has no
// versioning operation, so this readiness probe uses the native client.
func (s *Store) CheckVersioning(ctx context.Context) error {
	out, err := s.client.Raw().GetBucketVersioning(ctx, &sdk.GetBucketVersioningInput{Bucket: aws.String(s.bucket)})
	if err != nil {
		return err
	}
	if out.Status != types.BucketVersioningStatusEnabled {
		return port.ErrStorageMisconfig
	}
	return nil
}
