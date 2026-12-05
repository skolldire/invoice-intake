package s3

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/skolldire/go-engine/aws/storage/storagetest"
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
)

func TestSignedUploadContract(t *testing.T) {
	ctx := t.Context()
	fixture := storagetest.New()
	store := &Store{client: fixture, now: time.Now}
	const key = "tenant/document"
	if _, err := store.Confirm(ctx, key, 5, checksum("%PDF-")); !errors.Is(err, port.ErrUploadMissing) {
		t.Fatalf("confirm missing upload: %v", err)
	}
	write := func(ctx context.Context, body string) {
		t.Helper()
		up, err := store.PresignUpload(ctx, key, int64(len(body)), checksum(body), "application/pdf", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		headers := http.Header(up.Headers)
		if headers.Get("Content-Type") != "application/pdf" {
			t.Fatal("presigned upload did not expose the required MIME header")
		}
		if err := fixture.PutPresigned(ctx, up.URL, headers, strings.NewReader(body)); err != nil {
			t.Fatal(err)
		}
	}
	write(ctx, "%PDF-")
	confirmed, err := store.Confirm(ctx, key, 5, checksum("%PDF-"))
	if err != nil || confirmed.ContentType != "application/pdf" || confirmed.ETag == "" || confirmed.VersionID == "" {
		t.Fatalf("confirmed metadata: %+v, %v", confirmed, err)
	}
	write(ctx, "later")
	if _, err := store.Confirm(ctx, key, 5, checksum("%PDF-")); !errors.Is(err, port.ErrUploadMismatch) {
		t.Fatalf("wrong checksum: %v", err)
	}
	head, err := store.Head(ctx, key, confirmed.VersionID, 4)
	if err != nil || string(head) != "%PDF" {
		t.Fatalf("pinned range: %q, %v", head, err)
	}
}

func checksum(body string) string {
	sum := sha256.Sum256([]byte(body))
	return base64.StdEncoding.EncodeToString(sum[:])
}
