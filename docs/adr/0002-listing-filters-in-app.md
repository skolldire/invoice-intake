# ADR 0002: Filter listings in the application; a category GSI is the next step

Status: accepted

## Context

`GET /v1/invoices?from=&to=&category=&kind=&cursor=` reads listing rows through one global secondary index:

- `GSI1PK = TENANT#<tenantID>#MONTH#<yyyy-mm>`
- `GSI1SK = <yyyy-mm-dd>#<invoiceID>`, read newest first

`aws/table.QueryPage` v0.2.0 supports only a sort-key prefix. It has no range condition and no filter expression.

## Decision

- A `from`/`to` range walks the month partitions it covers, newest first. The first and last months are trimmed in the application, in one function (`listing.position`), which is marked for replacement by a range key condition once `aws/table` supports one.
- `category` and `kind` are filtered in the application.
- The server fills the page. It keeps reading index pages, each sized to the items still missing, until it has `limit` items, the range is exhausted, or it has spent its read budget (`listing.max_index_pages`, default 3). Only then does it return a cursor. A page shorter than `limit` with a cursor means the budget ran out; the client continues with the cursor.
- The cursor holds the month, the go-engine cursor and a hash of tenant and filters. The query key already contains the tenant, and go-engine binds its cursor to that key. The hash also rejects reuse with different filters.

## Evolution: a GSI per category

Add `GSI2PK = TENANT#<t>#MONTH#<m>#CAT#<category>` (same sort key) and route `category` filters to it.

Turn it on when, for real tenants, both of these hold for several weeks:

- more than 5% of filtered list requests return a short page because the budget ran out, **or** p95 index pages read per filtered request exceed 2; **and**
- `category` is present in at least 20% of list requests.

Before that, it costs an extra write per listing change and more projection code for little gain. `kind` has two values and stays in-app unless the same metrics say otherwise for it. To roll it out, write GSI2 keys on every listing row, backfill by re-projecting, then switch reads.
