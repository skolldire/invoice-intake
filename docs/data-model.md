# Data model

One DynamoDB table with string keys `PK` and `SK`, and one global secondary index, `gsi1` (`GSI1PK`, `GSI1SK`, projection ALL).

## Rows

| Row | PK | SK | Owner | Written by |
| --- | --- | --- | --- | --- |
| state | `TENANT#<t>#INVOICE#<i>` | `state` | aws/durable | reservation; `Stage`; `ApplyOnce` |
| outbox | same | `outbox#<eventID>` | aws/durable | `Stage`; deleted by `DispatchPage` after publish |
| inbox | same | `inbox#<sha256(consumer, eventID)>` | aws/durable | `ApplyOnce` |
| idempotency | `TENANT#<t>` | `IDEMPOTENCY#<sha256(key)>` | application | reservation |
| listing | `TENANT#<t>` | `INVOICE#<i>` (+ `GSI1PK=TENANT#<t>#MONTH#<m>`, `GSI1SK=<date>#<i>`) | application | `Stage`/`ApplyOnce` extra row |
| monthly totals | `TENANT#<t>` | `TOTALS#<month>#<outcome>#<currency>#<category>` | application | `ApplyOnce` extra row only |
| registry | `REGISTRY#<shard>` | `TENANT#<t>#INVOICE#<i>` | application | reservation; deleted by relay reconciliation |
| dispatch signal | `DISPATCH#<shard>` | `TENANT#<t>#INVOICE#<i>` | application | `Stage` extra row; deleted by relay |

Registry and signal rows are spread over 8 shards (FNV-32 of the aggregate) to avoid a hot partition.

## Authoritative state and projections

- `state` is authoritative. `GET /v1/invoices/{id}` reads it with a consistent read.
- Listing rows and monthly totals are read models. They are written **in the same transaction** as the state change (`TxRows`), so they cannot drift and need no repair job. The totals change only inside `ApplyOnce`, which protects them with the inbox: a redelivered event cannot count twice.
- The listing date is the document date when extracted, otherwise the upload date (`date_source`). Pending uploads have no listing row; a row appears at confirmation and moves to the document month when processing completes.
- Lag: the listing is read through a GSI, which DynamoDB updates asynchronously (typically under a second). The totals rows are read from the base table.

> **Pending go-engine.** `durable.Stage` and `durable.ApplyOnce` v0.1.0 cannot add rows to their transaction, and there is no operation that creates the initial state without an event. Until they ship, the DynamoDB adapter refuses extra rows and reservations with `port.ErrAwaitingEngine` instead of writing them outside the transaction. The local flow uses the in-memory adapter, which applies the same atomic contract.

## Relay

- **Fast loop** (`relay.poll_interval`): pages through dispatch signals, drains each aggregate's outbox with `DispatchPage`, then deletes the signal.
- **Reconciliation** (`relay.reconcile_interval`): pages through the registry and drains every outbox, so an event is published even if its signal was lost.
- **Retiring a registry entry** is safe when the invoice is terminal and its outbox is empty: no further event can be staged. It is also retired when a `pending_upload` reservation is older than `relay.reservation_ttl`, because its URL has long expired. A confirmation after that still publishes through its transactional signal.
- Publish and acknowledge are separate operations. If SQS accepted a message and the acknowledgement failed, the event is published again, and the worker inbox makes the second delivery a no-op.

## Size limits

- State is bounded by the domain: at most 50 line items and 200 bytes per text field. The full extraction is stored in S3 at `tenants/<t>/invoices/<i>/extraction.json`. aws/durable caps state at 300 KiB.
- Event bodies are about 250 bytes, validated against 16 KiB (durable allows 200 KiB). Headers carry only correlation IDs.
