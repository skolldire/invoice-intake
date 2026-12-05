# invoice-intake

A Go service for invoices and receipts. It verifies uploads to versioned S3, extracts expense data with asynchronous Textract, classifies expenses, and serves document and monthly reports. The domain models both kinds as an `ExpenseDocument`.

## Data flow

```mermaid
sequenceDiagram
    actor Client
    participant API
    participant S3 as Versioned S3
    participant DB as DynamoDB
    participant Scheduler as EventBridge
    participant Relay as Relay Lambda
    participant SQS
    participant Worker
    participant Textract
    participant Model as Classifier

    Client->>API: POST /v1/expense-documents
    API->>DB: Reserve pending_upload at version 1
    Note over API,DB: One transaction saves state, idempotency key and relay locator
    API-->>Client: Document ID, presigned PUT URL and required headers
    Client->>S3: PUT document bytes directly
    Client->>API: POST /v1/expense-documents/{id}/confirm
    API->>S3: Verify size, SHA-256, MIME and file signature
    S3-->>API: Confirmed object version
    API->>DB: Commit queued, pinned version, outbox, listing and signal
    API-->>Client: Queued document and logical event ID
    Scheduler->>Relay: Invoke on schedule
    Relay->>DB: Read dispatch signals and reconcile pending outbox
    Relay->>SQS: Publish document.queued and trace headers
    Relay->>DB: Acknowledge outbox after publish
    SQS->>Worker: Invoke the worker with an SQS event
    Worker->>Textract: Start analysis for the pinned S3 version
    Worker->>DB: Save JobID and processing state
    Worker->>Textract: Fetch analysis result pages
    Worker->>Model: Classify the extracted expense
    Worker->>DB: Commit terminal state, inbox, listing and totals
    Client->>API: GET document, listing or monthly report
    API->>DB: Read state or projections
    API-->>Client: Return current result
```

SQS carries event metadata and the confirmed object version. S3 holds the file bytes. The relay can resend an event after a failed acknowledgement, so the terminal transaction deduplicates by logical event ID. A pending Textract job is retried through the queue, and terminal failures are recorded on the document.

## HTTP API

Send `X-Tenant-ID` on every request. In production a trusted gateway must derive this header from authenticated identity and overwrite any client-supplied value. See [ADR 0003](docs/adr/0003-tenant-identity.md).

| Route | Contract |
| --- | --- |
| `POST /v1/expense-documents` | Send `Idempotency-Key` and JSON with `kind` (`invoice` or `receipt`), byte `size`, base64 SHA-256 digest `sha256` and `mime` (`application/pdf`, `image/png` or `image/jpeg`). The `201` response contains `document` and `upload` with `url`, `method`, `headers` and `expires_at`. Send all returned headers, including `Content-Type`, in the PUT. |
| `POST /v1/expense-documents/{id}/confirm` | Queues the verified version. Repeating confirmation returns the saved version and event ID. A missing object returns `409 upload_missing`. A size or checksum mismatch returns `422 upload_mismatch`. A file signature or media type mismatch returns `422 content_type_mismatch` and marks the document failed. |
| `GET /v1/expense-documents/{id}` | Returns the authoritative state via a consistent read. |
| `GET /v1/expense-documents?from=&to=&category=&kind=&cursor=&limit=` | Lists within an inclusive date range, newest first. The default range is the last 31 days. Follow `next_cursor` even if the page is short. Use the same tenant and filters throughout a listing. |
| `GET /v1/reports/monthly?month=YYYY-MM` | Reports totals by currency and category in integer minor units, plus `without_total` and `failed` counts. |

To renew an expired upload URL, repeat the reservation POST with the same tenant, `Idempotency-Key` and body. A `200` response carries the same ID and a fresh URL while the document is pending. A changed body with the same key returns `409 idempotency_conflict`.

The legacy `/v1/invoices` routes, `invoice` response field and `invoice.queued` event with `invoice_id` remain available. The reservation determines the event contract for that document, even if confirmation uses the other route. Both event shapes use the same worker. Each reservation emits one logical event.

Listings use the extracted document date when available, otherwise the UTC reservation date. The DynamoDB GSI can lag the authoritative state. Totals are updated in the terminal transaction and read through the base table, with eventual read consistency. See [the data model](docs/data-model.md).

## Go workspace

The workspace contains three self-contained Go modules. Each owns its entry point, configuration, image, tests, and application code. Read each module's `main.go` and its own `internal/app` to see which clients it constructs.

| Module | What it owns |
| --- | --- |
| [invoice-api](invoice-api/README.md) | HTTP routes, verified S3 uploads, document queries, and local infrastructure provisioning. |
| [relay-lambda](relay-lambda/README.md) | Outbox reconciliation in DynamoDB, SQS publication, and the scheduled Lambda handler. |
| [worker-lambda](worker-lambda/README.md) | SQS event handling, Textract, classification, and terminal writes. |

The modules exchange durable DynamoDB records and versioned SQS event payloads. The API and worker each define the document and event fields they read or write. [The data model](docs/data-model.md) documents those contracts. Each module pins published go-engine versions and builds from its own directory with `GOWORK=off`. There are no local Go module replacements. `INVOICE_INTAKE_ENV` selects a profile under that module's `config/`; `INVOICE_INTAKE_*` environment variables can override scalar settings.

```sh
go build ./invoice-api/... ./relay-lambda/... ./worker-lambda/...
```

## Production topology

The [CloudFormation template](deploy/template.yaml) defines a JWT-protected HTTP API Gateway and a private Fargate API service. An EventBridge rule invokes `relay-lambda` every minute by default. Each invocation drains pending dispatch signals and reconciles the registry, then returns. Lambda concurrency is limited to one. Failed publications stay in the outbox for a later tick. This schedule adds up to about one minute before a freshly queued document is published under normal conditions, with additional delay possible on retries or backlog.

The SQS event source mapping invokes `worker-lambda` directly. It processes one message per invocation and caps concurrency with `WorkerConcurrency` (default 5). The worker deduplicates by logical event ID. The template includes alarms for queue age, visible DLQ messages and errors in both Lambda functions. Set `AlarmTopicArn` to notify operators.

The stack takes a published Linux AMD64 API image, a VPC and private subnets across two availability zones, a trusted JWT issuer/audience/scope, separate relay and worker ZIPs in S3, and a Bedrock model or inference profile. API Gateway overwrites `X-Tenant-ID` from the verified `tenant_id` claim. Validate identity and run both Lambdas in a staging account before routing production traffic.

To build the deployment artifacts without uploading them:

```sh
docker build --platform linux/amd64 -t invoice-api ./invoice-api
for module in relay-lambda worker-lambda; do
  bundle=$(mktemp -d)
  GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o "$bundle/bootstrap" "./$module"
  cp -R "$module/config" "$bundle/"
  (cd "$bundle" && zip -r "$module.zip" bootstrap config)
  printf '%s\n' "$bundle/$module.zip"
done
```

Textract `IN_PROGRESS` retries within the delivery and job-age limits. Failed, unknown and expired jobs become terminal failures. `PARTIAL_SUCCESS` keeps the available extraction and marks it partial. The classifier uses Bedrock with IAM in the production profile. To use a running Ollama instance, choose `INVOICE_INTAKE_CLASSIFIER_PROVIDER=openai` and set `INVOICE_INTAKE_CLASSIFIER_OPENAI_ENDPOINT` and `INVOICE_INTAKE_CLASSIFIER_OPENAI_MODEL`. The shipped profiles have no secret or Parameter Store dependency. Bedrock uses IAM, local Ollama can run without credentials, and operational names already come from YAML and environment bindings.

## Run locally

Requirements are Docker Compose, the official AWS Emulator image (default `go-engine-aws-emulator:latest`, override with `AWS_EMULATOR_IMAGE`), and `jq` and `openssl` for the demo.

```sh
docker compose up --build --remove-orphans
```

The emulator runs with SigV4 validation enabled. Compose mounts the emulator CA and generated credentials into the three services. They share its network namespace so the presigned URL works from the host. The API provisions resources and reports readiness before relay and worker-lambda start. Local provisioning creates a versioned S3 bucket, SQS with a DLQ, and DynamoDB with the `gsi1` index. The API listens on `:8080` and `/live` and `/ready` on `:8081`.

```sh
./deploy/local/demo.sh
./deploy/local/demo.sh test/fixtures/documents/receipt.pdf receipt
curl -fsS 'http://localhost:8080/v1/expense-documents?from=2026-11-01&to=2026-11-30' -H 'X-Tenant-ID: acme' | jq
curl -fsS 'http://localhost:8080/v1/reports/monthly?month=2026-11' -H 'X-Tenant-ID: acme' | jq
```

### Why the Go Lambdas run in Compose

AWS Emulator 1.0.1046 accepted the Go worker ZIP and registered the function for both `provided.al2023` and `provided.al2`. Invocation returned `502 InvalidRuntimeException` for both runtimes. The emulator can connect SQS to a supported Lambda runtime, but this version cannot start our Go bootstrap. See the [AWS Emulator runtime issue](https://github.com/aws/aws-emulator/issues/32).

| Environment | Relay | Worker |
| --- | --- | --- |
| Local | Compose builds `relay-lambda/Dockerfile` and runs the Go outbox loop against emulated DynamoDB and SQS. | Compose builds `worker-lambda/Dockerfile`. A local adapter polls emulated SQS, wraps each delivery as a Lambda event, and calls the same Go handler used in production. The adapter acknowledges successful deliveries and retries failed ones. |
| Production | EventBridge invokes the relay Lambda on a schedule. Each invocation runs one outbox pass. | AWS Lambda's SQS event source mapping invokes the worker and handles acknowledgements and retries. |

In production, both functions use separate ZIPs with a Linux ARM64 `bootstrap` and the AWS Lambda `provided.al2023` runtime. Their Dockerfiles supply the local Compose images. See [AWS Lambda's ZIP packaging guide for Go](https://docs.aws.amazon.com/lambda/latest/dg/golang-package.html).

The local Textract fixture reads the confirmed S3 version. It selects the receipt fixture when the file contains “receipt” and the invoice fixture otherwise. The local profile also uses a rules classifier.

## Verification

GitHub Actions runs three workflows on pull requests and pushes to `main` or `master`. Each workflow can also run manually.

- [Go CI](.github/workflows/ci.yml) builds and tests each module with `GOWORK=off` and the race detector, publishes per-module coverage, checks the Linux ARM64 Lambda builds and runs `govulncheck`.
- [Lint](.github/workflows/lint.yml) checks Go formatting, runs `golangci-lint` per module and validates Compose, CloudFormation and shell syntax.
- [AWS Emulator integration](.github/workflows/integration.yml) builds AWS Emulator 1.0.961 from the official package, runs the integration suite and processes the two sample documents through Compose. It uses local emulator credentials.

### Reproduce the local end-to-end test

Run these commands from the repository root with Docker Compose, the AWS Emulator image, `curl`, `jq`, and `openssl` available:

```sh
docker compose up --build -d --wait
./deploy/local/verify-flow.sh
```

The script creates an isolated test tenant, reserves and uploads a sample invoice and receipt to versioned S3, confirms both uploads, and waits for the worker to process them through the relay and SQS. It copies the emulator CA from Compose when `AWS_CA_BUNDLE` is unset. Set `API` to use a different local API address.

The run with AWS Emulator **1.0.961** exited with code `0` and produced these results:

| Document | Vendor | Final state | Category | Total |
| --- | --- | --- | --- | --- |
| Invoice | Northwind Cloud Services LLC | `processed` | `software` | USD 1,080.00 |
| Receipt | CAFE LUNA S.A. | `processed` | `food` | EUR 23.10 |

The script also confirmed the November 2026 totals in minor units, fetched the listing in two pages, and verified that reusing a cursor with another tenant returned HTTP `400`. The run used emulated S3, DynamoDB and SQS, the local SQS delivery adapter, Textract fixtures, and the rules classifier.

### Build and test the Go modules

```sh
go test -race ./invoice-api/... ./relay-lambda/... ./worker-lambda/...  # emulator tests skip
./deploy/local/verify.sh           # build, full suite with the emulator, go vet
go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./invoice-api/... ./relay-lambda/... ./worker-lambda/...
```

The verification script copies the emulator CA and generated credentials and exports `GO_ENGINE_AWS_EMULATOR_ENDPOINT`, `AWS_CA_BUNDLE` and `AWS_SHARED_CREDENTIALS_FILE`. For an existing auth-enabled local emulator, supply those three variables when running the script.

| Evidence | Coverage |
| --- | --- |
| AWS Emulator 1.0.961 | HTTP replay and conflicts, signed MIME and checksum enforcement, pinned reads after overwrite, transactional outbox, lost-signal recovery, SQS headers, logical redelivery, one terminal update and totals increment, paginated ranges and tenant isolation. |
| `tabletest`, `storagetest`, `llmtest` | Adapter contracts for transactions, upload metadata and ranged reads, structured classification and throttling. |
| SQS on the emulator plus `lambdatest` | The local event source mapping and the Lambda handler, including partial batch failures. This exercises the Go handler contract. |
| Protocol fixtures | Emulator Textract `StartExpenseAnalysis` and `GetExpenseAnalysis` return `501` in the verified version. Local runs use Textract fixtures and the rules classifier. A signed Bedrock Runtime `Converse` call succeeds on this emulator version, which exercises its protocol response. |
| Optional providers | Real Ollama, Bedrock, Textract on AWS and execution of the `provided.al2023` binary are separate checks. |

The published Go module pins include `aws/table v0.3.0`, `aws/storage v0.3.0`, `aws/durable v0.2.0` and `config/yaml v0.1.0`.

## Layout

```
go.work                     workspace for the three independent modules
invoice-api/                HTTP application, config and Dockerfile
relay-lambda/               scheduled outbox publisher, config and Dockerfile
worker-lambda/              SQS worker, config and Dockerfile
deploy/                     production template and local verification scripts
docs/                       wire and data contracts, architecture decisions
docker-compose.yml          three modules connected to the local AWS Emulator
```
