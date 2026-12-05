package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/skolldire/go-engine/aws/durable"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/invoice-intake/invoice-api/internal/adapter/event"
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
	"github.com/skolldire/invoice-intake/invoice-api/internal/config"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
	"github.com/skolldire/invoice-intake/invoice-api/internal/testenv"
)

func TestVerifiedUploadAndOutboxOnEmulator(t *testing.T) {
	session := testenv.Session(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cfg, err := config.Load(ctx, func(key string) (string, bool) {
		values := map[string]string{
			"INVOICE_INTAKE_ENV":          "local",
			"INVOICE_INTAKE_CONFIG_DIR":   "../../config",
			"INVOICE_INTAKE_AWS_ENDPOINT": os.Getenv("GO_ENGINE_AWS_EMULATOR_ENDPOINT"),
		}
		v, ok := values[key]
		return v, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	name := testenv.Name(t, "e2e")
	cfg.Table.Name, cfg.Storage.Bucket, cfg.Queue.Name, cfg.DeadLetterQueue.Name = name, name, name, name+"-dlq"
	a, err := New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	api, _, err := a.API()
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(api)
	defer httpServer.Close()

	const tenant = "acme"
	const path = "/v1/expense-documents"
	const legacy = "/v1/invoices"
	const traceparent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
	pdf, err := os.ReadFile("testdata/invoice.pdf")
	if err != nil {
		t.Fatal(err)
	}
	reservation, _ := json.Marshal(map[string]any{"kind": "invoice", "size": len(pdf), "sha256": checksum(pdf), "mime": "application/pdf"})
	request := func(method, path, tenant, key string, body []byte, status int, out any) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, httpServer.URL+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Tenant-ID", tenant)
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Traceparent", traceparent)
		resp, err := httpServer.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != status {
			message, _ := io.ReadAll(resp.Body)
			t.Fatalf("%s %s: got %d, want %d: %s", method, path, resp.StatusCode, status, message)
		}
		if out != nil {
			if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
				t.Fatal(err)
			}
		}
	}
	type reservationResponse struct {
		Document document.ExpenseDocument `json:"document"`
		Invoice  document.ExpenseDocument `json:"invoice"`
		Upload   port.PresignedUpload     `json:"upload"`
	}
	var first, replay reservationResponse
	request("POST", path, tenant, "first", reservation, 201, &first)
	request("POST", path, tenant, "first", reservation, 200, &replay)
	if first.Document.ID == "" || first.Document.ID != replay.Document.ID {
		t.Fatalf("reservation replay got %q, want %q", replay.Document.ID, first.Document.ID)
	}
	changed := bytes.Replace(reservation, []byte("invoice"), []byte("receipt"), 1)
	request("POST", path, tenant, "first", changed, 409, nil)
	_, version, err := a.store.Load(ctx, tenant, first.Document.ID)
	if err != nil || version != 1 {
		t.Fatalf("reserved version %d: %v", version, err)
	}

	uploadClient := session.Raw().HTTPClient
	put := func(upload port.PresignedUpload, body []byte, mime string) int {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "PUT", upload.URL, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header = http.Header(upload.Headers).Clone()
		req.Header.Set("Content-Type", mime)
		resp, err := uploadClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if status := put(first.Upload, pdf, "image/png"); status != http.StatusForbidden {
		t.Fatalf("PUT with unsigned MIME: got %d, want 403", status)
	}
	bad := append([]byte(nil), pdf...)
	bad[len(bad)-1] ^= 1
	if status := put(first.Upload, bad, "application/pdf"); status < 400 {
		t.Fatalf("PUT with mismatched checksum: %d", status)
	}
	if status := put(first.Upload, pdf, "application/pdf"); status != 200 {
		t.Fatalf("PUT: %d", status)
	}
	idPath := path + "/" + string(first.Document.ID)
	var queued, confirmedAgain document.ExpenseDocument
	request("POST", idPath+"/confirm", tenant, "", nil, 200, &queued)
	request("POST", idPath+"/confirm", tenant, "", nil, 200, &confirmedAgain)
	if queued.Status != document.StatusQueued || queued.Upload.VersionID == "" || queued.Upload.ETag == "" ||
		!strings.HasPrefix(queued.EventID, "document.queued.") || queued.EventID != confirmedAgain.EventID || queued.Upload.VersionID != confirmedAgain.Upload.VersionID {
		t.Fatal("confirmation did not preserve the object version and event ID")
	}
	replacement := []byte("%PDF-1.7 receipt")
	overwrite, err := a.objects.PresignUpload(ctx, queued.Upload.Key, int64(len(replacement)), checksum(replacement), "application/pdf", time.Minute)
	if err != nil || put(overwrite, replacement, "application/pdf") != 200 {
		t.Fatalf("overwrite: %v", err)
	}

	records, err := table.New[durable.Record](session, cfg.Table, table.Dependencies{})
	if err != nil {
		t.Fatal(err)
	}
	agg := event.Aggregate(tenant, queued.ID)
	outbox, err := records.QueryPage(ctx, agg, table.PageOptions{QueryOptions: table.QueryOptions{SortPrefix: "outbox#"}})
	if err != nil || len(outbox.Items) != 1 {
		t.Fatalf("persisted outbox rows: %d, %v", len(outbox.Items), err)
	}
	_, version, err = a.store.Load(ctx, tenant, queued.ID)
	if err != nil || version != 2 {
		t.Fatalf("confirmed version %d: %v", version, err)
	}
	request("GET", idPath, "globex", "", nil, 404, nil)
}

func checksum(body []byte) string {
	digest := sha256.Sum256(body)
	return base64.StdEncoding.EncodeToString(digest[:])
}
