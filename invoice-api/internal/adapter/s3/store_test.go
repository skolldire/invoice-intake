package s3_test

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/skolldire/go-engine/aws/storage"
	"github.com/skolldire/invoice-intake/invoice-api/internal/adapter/s3"
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
	"github.com/skolldire/invoice-intake/invoice-api/internal/testenv"
)

func bucket(t *testing.T, versioned bool) *s3.Store {
	t.Helper()
	session := testenv.Session(t)
	name := fmt.Sprintf("it-%d", time.Now().UnixNano())
	raw := sdk.NewFromConfig(session.Raw(), func(o *sdk.Options) { o.UsePathStyle = true })
	if _, err := raw.CreateBucket(t.Context(), &sdk.CreateBucketInput{Bucket: aws.String(name)}); err != nil {
		t.Fatal(err)
	}
	if versioned {
		if _, err := raw.PutBucketVersioning(t.Context(), &sdk.PutBucketVersioningInput{Bucket: aws.String(name),
			VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err != nil {
			t.Fatal(err)
		}
	}
	c, err := storage.New(session, storage.Config{Bucket: name}, storage.Dependencies{})
	if err != nil {
		t.Fatal(err)
	}
	return s3.New(c, name, time.Now)
}

func put(t *testing.T, up port.PresignedUpload, body []byte) int {
	t.Helper()
	pem, err := os.ReadFile(os.Getenv("AWS_CA_BUNDLE"))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(pem)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
	req, _ := http.NewRequestWithContext(t.Context(), up.Method, up.URL, bytes.NewReader(body))
	for k, v := range up.Headers {
		req.Header[k] = v
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	return res.StatusCode
}

func wrongHeaders(original map[string][]string) map[string][]string {
	headers := maps.Clone(original)
	headers["Content-Type"] = []string{"image/png"}
	return headers
}

func digest(b []byte) string { s := sha256.Sum256(b); return base64.StdEncoding.EncodeToString(s[:]) }

func TestVerifiedUploadOnEmulator(t *testing.T) {
	store := bucket(t, true)
	ctx := t.Context()
	doc := []byte("%PDF-1.7 verified upload")
	key := "tenants/acme/invoices/abc12345/document"
	if err := store.CheckVersioning(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Confirm(ctx, key, int64(len(doc)), digest(doc)); !errors.Is(err, port.ErrUploadMissing) {
		t.Fatalf("before upload: %v", err)
	}
	up, err := store.PresignUpload(ctx, key, int64(len(doc)), digest(doc), "application/pdf", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if code := put(t, up, []byte("%PDF-1.7 different bytes!")); code < 400 {
		t.Fatalf("S3 accepted bytes that do not match the signed checksum and size: %d", code)
	}
	wrong := up
	wrong.Headers = wrongHeaders(up.Headers)
	if code := put(t, wrong, doc); code < 400 {
		t.Fatalf("S3 accepted mismatched Content-Type: %d", code)
	}
	if code := put(t, up, doc); code != http.StatusOK {
		t.Fatalf("upload status %d", code)
	}
	obj, err := store.Confirm(ctx, key, int64(len(doc)), digest(doc))
	if err != nil || obj.VersionID == "" {
		t.Fatalf("confirm: %+v %v", obj, err)
	}
	if _, err := store.Confirm(ctx, key, int64(len(doc)), digest([]byte("other"))); !errors.Is(err, port.ErrUploadMismatch) {
		t.Fatalf("checksum mismatch: %v", err)
	}
	head, err := store.Head(ctx, key, obj.VersionID, 5)
	if err != nil || string(head) != "%PDF-" {
		t.Fatalf("head %q %v", head, err)
	}

	up2, _ := store.PresignUpload(ctx, key, 9, digest([]byte("PNGxxxxxx")), "image/png", time.Minute)
	put(t, up2, []byte("PNGxxxxxx"))
	if head, _ := store.Head(ctx, key, obj.VersionID, 5); string(head) != "%PDF-" {
		t.Fatalf("version not pinned: %q", head)
	}
}

func TestUnversionedBucketIsNotReady(t *testing.T) {
	store := bucket(t, false)
	if err := store.CheckVersioning(t.Context()); !errors.Is(err, port.ErrStorageMisconfig) {
		t.Fatalf("got %v", err)
	}
}
