package s3

import (
	"context"
	"errors"
	"io"

	"github.com/skolldire/go-engine/aws/storage"
)

type Store struct{ client *storage.Client }

func New(client *storage.Client) *Store { return &Store{client: client} }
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

func (s *Store) PutArtifact(ctx context.Context, key string, v any) error {
	return storage.PutJSON(ctx, s.client, key, v)
}
