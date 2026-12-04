# invoice-intake

A reference Go service that receives invoices and receipts, verifies their upload, extracts their data with Amazon Textract, classifies the expense with an LLM, and lets you query the results. It is built with hexagonal architecture on published [go-engine](https://github.com/skolldire/go-engine) modules.

An `Invoice` is any expense document received; its `kind` is `invoice` or `receipt`.

```
client ──POST /v1/invoices──────────► api ── reserve (pending_upload) + presigned PUT
client ──PUT bytes (size, SHA-256)──► S3 (versioned)
client ──POST /v1/invoices/{id}/confirm► api ── verify size, checksum, file signature, VersionID
                                            └─ one transaction: queued + invoice.queued outbox + listing row + relay signal
relay  ── DispatchPage ─────────────► SQS invoice.queued
worker (polling or Lambda) ─────────► Textract async (start → poll pages) ─► LLM classify
                                            └─ ApplyOnce: processed|failed + listing row + monthly totals
client ──GET /v1/invoices[/{id}], /v1/reports/monthly
```

## API

All routes need `X-Tenant-ID` (see [ADR 0003](docs/adr/0003-tenant-identity.md) for production identity). Errors are `application/problem+json` with a stable `code`.

| Route | Purpose |
| --- | --- |
| `POST /v1/invoices` | Header `Idempotency-Key`; body `{"kind","size","sha256","mime"}`. `sha256` is the base64 of the raw digest; `mime` is one of `application/pdf`, `image/png`, `image/jpeg`. Returns `201` with the invoice in `pending_upload` and `upload: {url, method, headers, expires_at}`. Upload the bytes with exactly those headers. |
| `POST /v1/invoices/{id}/confirm` | Verifies the stored object and queues it. `409 upload_missing`, `422 upload_mismatch` (upload again), `422 content_type_mismatch` (the invoice is marked `failed` and not queued), `503 storage_misconfigured` without bucket versioning. Repeating it returns the same version and event ID. |
| `GET /v1/invoices/{id}` | Authoritative state, read consistently. |
| `GET /v1/invoices?from=&to=&category=&kind=&cursor=&limit=` | Newest document date first; default range is the last 31 days. A short page with `next_cursor` means the read budget ran out; keep paging ([ADR 0002](docs/adr/0002-listing-filters-in-app.md)). |
| `GET /v1/reports/monthly?month=YYYY-MM` | Totals of processed documents, per currency (never converted) and category, in minor units, plus `without_total` and `failed` counts. |

**Renewing an expired upload URL.** Repeat `POST /v1/invoices` with the same `Idempotency-Key` and the same body. It returns `200` with the same invoice ID and a freshly signed URL while the invoice is still `pending_upload`. The same key with a different body returns `409 idempotency_conflict`.

Operations listen separately: `GET /live` and `GET /ready`. Readiness checks bucket versioning and the store.

## Run locally

Requirements: Go 1.27, Docker, `jq`, `openssl`, and the AWS Emulator image (`go-engine-aws-emulator:latest`, or set `AWS_EMULATOR_IMAGE`).

```sh
./deploy/local/emulator.sh            # start the emulator; create the versioned bucket, queues and table
source .local/env                     # AWS_CA_BUNDLE, test credentials, GO_ENGINE_AWS_EMULATOR_ENDPOINT
GOWORK=off go run ./cmd/local         # api :8080, operations :8081, relay and polling worker in one process
```

In another terminal:

```sh
./deploy/local/demo.sh                                              # invoice → processed (software, USD)
./deploy/local/demo.sh test/fixtures/documents/receipt.pdf receipt  # receipt → processed (food, EUR)
curl -s 'localhost:8080/v1/invoices?from=2026-11-01&to=2026-11-30' -H 'X-Tenant-ID: acme' | jq
curl -s 'localhost:8080/v1/reports/monthly?month=2026-11' -H 'X-Tenant-ID: acme' | jq
```

The fake extractor picks the receipt fixture when the uploaded bytes contain "receipt", otherwise the invoice fixture. It reports `IN_PROGRESS` once per job (`extractor.pending_polls`), so the SQS redelivery path runs on every document.

To use Ollama instead of the local rules model, set `classifier.provider: openai` in `deploy/local/config.yaml`, with `classifier.openai.endpoint` and `classifier.openai.model` pointing at your Ollama server.

`cmd/api`, `cmd/relay`, `cmd/worker` and `cmd/worker-lambda` are the separate production composition roots. With `persistence: memory` they do not share state, so locally use `cmd/local`.

## What is tested, and how

| Area | Evidence | Command |
| --- | --- | --- |
| Domain: states, money, anomalies, monthly report | unit tests | `GOWORK=off go test ./...` |
| Use cases: idempotency, confirmation, MIME rejection, lost checkpoint, duplicate delivery, extraction budget, Retry-After budget, listing | in-memory store and application fakes | same |
| HTTP: tenant, problem+json, body limits, routes | `httptest` | same |
| Textract mapping, pagination, amounts and dates | fake async API with invoice and receipt fixtures | same |
| LLM: prompt v1, schema, one retry on invalid output, throttling, prompt injection | `llmtest` and the rules provider | same |
| Relay: retries, lost signals, retirement | in-memory store | same |
| S3: presigned PUT with SHA-256, confirm, VersionID, ranged read of a version, versioning check | **AWS Emulator** | `source .local/env && GOWORK=off go test ./...` |
| DynamoDB: durable `Stage`/`ApplyOnce`/`DispatchPage`, version conflicts, inbox replay and conflict, GSI paging, tenant-bound cursors | **AWS Emulator** | same |
| Same message through polling (SQS on the emulator) and Lambda (`lambdatest`): same domain result, inbox deduplication and error classes | **AWS Emulator** + `lambdatest` | same |
| End-to-end local flow (`demo.sh`) | **AWS Emulator** + fakes | see above |
| Async Textract against AWS, Bedrock, Ollama | **opt-in, not automated yet** | point the config at real services |

Emulator tests skip when `GO_ENGINE_AWS_EMULATOR_ENDPOINT` is unset. The emulator answers `501 NotImplemented` to `StartExpenseAnalysis`, so asynchronous Textract runs on the fake locally.

## Pending go-engine capabilities

These are deliberately not worked around. Search the code for `TODO(go-engine`.

| Needed | Where | Today |
| --- | --- | --- |
| Create the initial state without an event, with extra rows in the same transaction (`durable.Create` or similar) | `dynamo.Store.Reserve` | returns `port.ErrAwaitingEngine` (HTTP 501); the in-memory adapter implements `port.InvoiceReservations` |
| Extra rows in `durable.Stage` and `durable.ApplyOnce` (listing, relay signal, monthly totals) | `dynamo.Store.StageQueued`, `ApplyOnce` | rows are refused with `ErrAwaitingEngine`, never written after the commit |
| Range key conditions in `aws/table` | `listing.position` | month partitions trimmed in the application |
| `router/middleware.LimitBody` answers an oversized `Content-Length` with a plain-text 413 | HTTP | streamed bodies get problem+json; declared lengths get the middleware's plain 413 |

When the new versions ship: update `go.mod`, replace the TODOs with the published APIs, switch `persistence` to `dynamodb`, remove the manual range trimming, and use `tabletest`/`storagetest` where they cover the cases.

## Layout

```
cmd/{api,relay,worker,worker-lambda,local}   composition roots
internal/domain/invoice                       aggregate, Kind, states, Money, categories, anomalies (stdlib only)
internal/application/{port,usecase}           ports and the six use cases
internal/adapter/{http,sqs,event,dynamo,memory,listing,relay,s3,textract,llm}
internal/{app,config,testenv}                 assembly, YAML, emulator test helpers
deploy/local                                  emulator bootstrap, local config, demo
deploy/template.yaml                          reference CloudFormation (not deployed)
docs/adr, docs/data-model.md
```

Check that a clean consumer builds without workspaces or local replaces: `GOWORK=off go build ./... && GOWORK=off go vet ./...`.
