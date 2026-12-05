# ADR 0001: Each worker step is applied once per event

Status: accepted

## Context

Processing an expense document has two durable checkpoints:

1. **Start**: the Textract job ID is known and the document moves `queued → processing`.
2. **Process**: the extraction and classification are complete and the document moves to `processed` or `failed`.

SQS delivers at least once, and the relay can publish the same event again when SQS accepted it but the outbox acknowledgement failed. Two deliveries can also run concurrently after a visibility timeout. `aws/durable` offers two ways to change state: `StageWithOptions` (state plus a new outbox event) and `ApplyOnceWithOptions` (state plus an inbox marker keyed by consumer and event ID). It has no "change state only" operation.

## Decision

Each checkpoint is an `ApplyOnceWithOptions` call with its own consumer:

| Step | Consumer | Event ID | Transition |
| --- | --- | --- | --- |
| Start | `invoice-worker/start` | logical queued event ID | `queued → processing` + `JobID` |
| Process | `invoice-worker/process` | same | `processing → processed \| failed` (also `queued → failed` for unreadable documents) |
| Reject upload | `invoice-api/confirm` | `upload.rejected.<versionID>` | `pending_upload → failed` |

The inbox key is `(consumer, eventID)`. The fingerprint is the SHA-256 of the canonical `DocumentQueued` payload, preserving the legacy `invoice_id` shape when present, re-encoded from the typed struct, so both transports produce the same bytes. A replay with the same payload is a no-op. The same ID with a different payload is `ErrEventConflict`, which the transports treat as permanent.

Each step really is an action that happens once per event. The start checkpoint records which provider job belongs to this event, and the process step records its single terminal outcome. Keeping them as separate consumers lets the start marker exist while the process step is still pending, and the monthly totals change only inside a terminal transaction, so they are counted exactly once.

## Consequences

- **Lost JobID.** Textract may accept a job and the start transaction may never commit. The document then stays `queued`, and the redelivery calls `StartExpenseAnalysis` again with the same token, derived from tenant, document and object version, and the same version. Textract is expected to return the job it already accepted for that token. *(Not yet verified against real Textract: the emulator does not implement `StartExpenseAnalysis`, and the local fake models this behavior. If the token window has expired, the cost is a duplicate job, not wrong data.)* The application does not need a "Textract started" record outside the transaction.
- **External calls can repeat.** The worker checks for a terminal state before calling any provider. A crash between the provider call and the commit, or two concurrent deliveries, can still repeat `GetExpenseAnalysis` (a read) and the model call (it costs tokens). Only the database effect is single.
- **Two inbox rows per processed document.** They are bounded and live with the aggregate. They are retained as long as the document.
- When go-engine adds a plain conditional state update, the start checkpoint could use it. The inbox marker would still be useful to detect payload conflicts, so this ADR would not necessarily change.
