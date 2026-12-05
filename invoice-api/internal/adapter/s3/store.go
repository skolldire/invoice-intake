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
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
)

type objects interface {
	storage.Storage
	storage.VerifiedUploader
	OpenWithOptions(context.Context, string, storage.OpenOptions) (*storage.Download, error)
}

type Store struct {
	client     objects
	versioning func(context.Context) (*sdk.GetBucketVersioningOutput, error)
	now        func() time.Time
}

func New(client *storage.Client, bucket string, now func() time.Time) *Store {
	return &Store{client: client, now: now, versioning: func(ctx context.Context) (*sdk.GetBucketVersioningOutput, error) {
		return client.Raw().GetBucketVersioning(ctx, &sdk.GetBucketVersioningInput{Bucket: aws.String(bucket)})
	}}
}

func (s *Store) PresignUpload(ctx context.Context, key string, size int64, sha256, contentType string, ttl time.Duration) (port.PresignedUpload, error) {
	up, err := s.client.PresignUploadWithOptions(ctx, key, storage.UploadSpec{Size: size, SHA256: sha256}, ttl, storage.UploadOptions{ContentType: contentType})
	if err != nil {
		return port.PresignedUpload{}, err
	}
	return port.PresignedUpload{URL: up.URL, Method: "PUT", Headers: up.Headers, ExpiresAt: s.now().Add(ttl).UTC()}, nil
}

func (s *Store) Confirm(ctx context.Context, key string, size int64, sha256 string) (port.ConfirmedObject, error) {
	c, err := s.client.ConfirmUploadWithMetadata(ctx, key, storage.UploadSpec{Size: size, SHA256: sha256})
	switch {
	case errors.Is(err, core.ErrNotFound):
		return port.ConfirmedObject{}, port.ErrUploadMissing
	case errors.Is(err, storage.ErrUploadSizeMismatch), errors.Is(err, storage.ErrUploadChecksumMismatch), errors.Is(err, storage.ErrUploadChecksumUnavailable):
		return port.ConfirmedObject{}, fmt.Errorf("%w: %w", port.ErrUploadMismatch, err)
	case err != nil:
		return port.ConfirmedObject{}, err
	}
	return port.ConfirmedObject{VersionID: c.VersionID, ETag: c.ETag, ContentType: c.ContentType}, nil
}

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

func (s *Store) CheckVersioning(ctx context.Context) error {
	out, err := s.versioning(ctx)
	if err != nil {
		return err
	}
	if out.Status != types.BucketVersioningStatusEnabled {
		return port.ErrStorageMisconfig
	}
	return nil
}
