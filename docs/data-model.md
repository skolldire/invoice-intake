# Data model

One DynamoDB table with string keys `PK` and `SK`, and one global secondary index, `gsi1` (`GSI1PK`, `GSI1SK`, projection ALL).

## Rows

| Row | PK | SK | Owner | Written by |
| --- | --- | --- | --- | --- |
| state | `TENANT#<t>#INVOICE#<i>` | `state` | aws/durable | `Create`; `StageWithOptions`; `ApplyOnceWithOptions` |
| outbox | same | `outbox#<eventID>` | aws/durable | `StageWithOptions`; acknowledged by `DispatchPage` after publish |
| inbox | same | `inbox#<sha256(consumer, eventID)>` | aws/durable | `ApplyOnceWithOptions` |
| idempotency | `TENANT#<t>` | `IDEMPOTENCY#<sha256(key)>` | application | reservation |
| listing | `TENANT#<t>` | `INVOICE#<i>` (+ `GSI1PK=TENANT#<t>#MONTH#<m>`, `GSI1SK=<date>#<i>`) | application | `StageWithOptions`/`ApplyOnceWithOptions` extra row |
| monthly totals | `TENANT#<t>` | `TOTALS#<month>#<outcome>#<currency>#<category>` | application | `ApplyOnceWithOptions` extra row only |
| registry | `REGISTRY#<shard>` | `TENANT#<t>#INVOICE#<i>` | application | reservation; deleted by relay reconciliation |
| dispatch signal | `DISPATCH#<shard>` | `TENANT#<t>#INVOICE#<i>` | application | `StageWithOptions` extra row; deleted by relay |

Registry and signal rows are spread over 8 shards (FNV-32 of the aggregate) to avoid a hot partition.

Totals store the bucket descriptor in `Body` and use DynamoDB numeric `ADD` for `Count` and `Minor`. The operation shares the inbox transaction, so concurrent documents can increment the same bucket.

## Authoritative state and projections

- `state` is authoritative. `GET /v1/expense-documents/{id}` reads it with a consistent read.
- Listing rows and monthly totals are read models. They are written **in the same transaction** as the state change (`TxRows`), so they cannot drift and need no repair job. The totals change only inside `ApplyOnceWithOptions`, which protects them with the inbox: a redelivered event cannot count twice.
- The listing date is the document date when extracted, otherwise the upload date (`date_source`). Pending uploads have no listing row; a row appears at confirmation and moves to the document month when processing completes.
- The listing uses an asynchronously updated GSI and an inclusive `BETWEEN` sort-key condition. Totals use eventual reads from the base table.


## Relay

- **Fast loop** (`relay.poll_interval`): pages through dispatch signals, drains each aggregate's outbox with `DispatchPage`, then deletes the signal.
- **Reconciliation** (`relay.reconcile_interval`): pages through the registry and drains every outbox, so an event is published even if its signal was lost.
- **Retiring a registry entry** is safe when the invoice is terminal and its outbox is empty: no further event can be staged. It is also retired when a `pending_upload` reservation is older than `relay.reservation_ttl`, because its URL has long expired. Confirmation refreshes the locator with the signal. Expiry cleanup uses a conditional delete so it cannot remove a locator refreshed by a concurrent confirmation.
- Publish and acknowledge are separate operations. If SQS accepted a message and the acknowledgement failed, the event is published again, and the worker inbox makes the second delivery a no-op.

## Size limits

- State is bounded by the domain: at most 50 line items and 200 bytes per text field. The full extraction is stored in S3 at `tenants/<t>/invoices/<i>/extraction.json`. aws/durable caps state at 300 KiB.
- Event bodies are about 250 bytes, validated against 16 KiB (durable allows 200 KiB). Headers carry tenant and document identifiers, request IDs and optional trace context.
