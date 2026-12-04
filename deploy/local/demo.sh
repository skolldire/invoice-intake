#!/usr/bin/env bash
# Uploads a document through the local API (docker compose up) and waits for
# its classification. Usage: ./deploy/local/demo.sh [file] [kind] [tenant]
set -euo pipefail
file=${1:-test/fixtures/documents/invoice.pdf}
kind=${2:-invoice}
tenant=${3:-acme}
api=${API:-http://127.0.0.1:8080}
# The presigned URL points at the emulator; trust its generated CA.
mkdir -p .local
docker compose cp aws-emulator:/home/emulator/.aws/emulator/9297/ca.pem .local/ca.pem >/dev/null 2>&1
AWS_CA_BUNDLE=.local/ca.pem

case "$file" in *.png) mime=image/png ;; *.jpg|*.jpeg) mime=image/jpeg ;; *) mime=application/pdf ;; esac
size=$(wc -c < "$file" | tr -d ' ')
sha=$(openssl dgst -sha256 -binary "$file" | base64)
key=${IDEMPOTENCY_KEY:-demo-$(date +%s%N)}

reserved=$(curl -sS -X POST "$api/v1/invoices" -H "X-Tenant-ID: $tenant" -H "Idempotency-Key: $key" \
  -H 'Content-Type: application/json' -d "{\"kind\":\"$kind\",\"size\":$size,\"sha256\":\"$sha\",\"mime\":\"$mime\"}")
id=$(jq -r .invoice.id <<<"$reserved")
url=$(jq -r .upload.url <<<"$reserved")
echo "reserved $id"

headers=()
while IFS= read -r h; do headers+=(-H "$h"); done < <(jq -r '.upload.headers | to_entries[] | "\(.key): \(.value[0])"' <<<"$reserved")
curl -sS --fail --cacert "$AWS_CA_BUNDLE" -X PUT "${headers[@]}" --data-binary "@$file" "$url" -o /dev/null
echo "uploaded to S3"

curl -sS -X POST "$api/v1/invoices/$id/confirm" -H "X-Tenant-ID: $tenant" | jq '{status, event_id, version: .upload.version_id, problem: .code}'
for _ in $(seq 1 30); do
  status=$(curl -sS "$api/v1/invoices/$id" -H "X-Tenant-ID: $tenant" | jq -r .status)
  [[ $status == processed || $status == failed ]] && break
  sleep 1
done
curl -sS "$api/v1/invoices/$id" -H "X-Tenant-ID: $tenant" | jq '{id, kind, status, failure_reason, vendor: .extraction.vendor, total: .extraction.total, date: .extraction.document_date, category: .classification.category, vendor_normalized: .classification.vendor_normalized, anomalies, prompt: .classification.prompt_version}'
