#!/usr/bin/env bash
# Black-box checks against the running three-module Compose stack.
set -euo pipefail
cd "$(dirname "$0")/../.."

api=${API:-http://127.0.0.1:8080}
tenant="verify-$(openssl rand -hex 8)"

bash deploy/local/demo.sh invoice-api/internal/app/testdata/invoice.pdf invoice "$tenant"
bash deploy/local/demo.sh test/fixtures/documents/receipt.pdf receipt "$tenant"

report=$(curl -fsS "$api/v1/reports/monthly?month=2026-11" -H "X-Tenant-ID: $tenant")
jq -e '(.currencies | length) == 2
  and any(.currencies[]; .currency == "USD" and .count == 1 and .by_category.software == 108000)
  and any(.currencies[]; .currency == "EUR" and .count == 1 and .by_category.food == 2310)' <<<"$report" >/dev/null

range="$api/v1/expense-documents?from=2026-11-01&to=2026-11-30&limit=1"
first=$(curl -fsS "$range" -H "X-Tenant-ID: $tenant")
cursor=$(jq -er '.next_cursor | @uri' <<<"$first")
second=$(curl -fsS "$range&cursor=$cursor" -H "X-Tenant-ID: $tenant")
jq -e '.items | length == 1 and .[0].kind == "receipt"' <<<"$first" >/dev/null
jq -e '.items | length == 1 and .[0].kind == "invoice"' <<<"$second" >/dev/null
code=$(curl -sS -o /dev/null -w '%{http_code}' "$range&cursor=$cursor" -H "X-Tenant-ID: ${tenant}-other")
[[ $code == 400 ]]
printf 'Verified both totals, pagination, and tenant-bound cursor.\n'
