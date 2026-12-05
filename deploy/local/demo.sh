#!/usr/bin/env bash
# Uploads a document through the local API (docker compose up) and waits for
# its classification. Usage: ./deploy/local/demo.sh [file] [kind] [tenant]
set -euo pipefail
file=${1:-invoice-api/internal/app/testdata/invoice.pdf}
kind=${2:-invoice}
tenant=${3:-acme}
api=${API:-http://127.0.0.1:8080}
# The presigned URL points at the emulator; trust its generated CA.
if [[ -z ${AWS_CA_BUNDLE:-} ]]; then
  mkdir -p .local
  docker compose cp aws-emulator:/home/emulator/.aws/emulator/9297/ca.pem .local/ca.pem >/dev/null
  AWS_CA_BUNDLE=.local/ca.pem
fi

case "$file" in *.png) mime=image/png ;; *.jpg|*.jpeg) mime=image/jpeg ;; *) mime=application/pdf ;; esac
size=$(wc -c < "$file" | tr -d ' ')
sha=$(openssl dgst -sha256 -binary "$file" | base64)
key=${IDEMPOTENCY_KEY:-demo-$(openssl rand -hex 12)}

reserved=$(curl -fsS -X POST "$api/v1/expense-documents" -H "X-Tenant-ID: $tenant" -H "Idempotency-Key: $key" \
  -H 'Content-Type: application/json' -d "{\"kind\":\"$kind\",\"size\":$size,\"sha256\":\"$sha\",\"mime\":\"$mime\"}")
id=$(jq -er .document.id <<<"$reserved")
url=$(jq -er .upload.url <<<"$reserved")
echo "reserved $id"

headers=()
while IFS= read -r h; do headers+=(-H "$h"); done < <(jq -r '.upload.headers | to_entries[] | "\(.key): \(.value[0])"' <<<"$reserved")
curl -sS --fail --cacert "$AWS_CA_BUNDLE" -X PUT "${headers[@]}" --data-binary "@$file" "$url" -o /dev/null
echo "uploaded to S3"

curl -fsS -X POST "$api/v1/expense-documents/$id/confirm" -H "X-Tenant-ID: $tenant" | jq '{status, event_id, version: .upload.version_id, problem: .code}'
for _ in $(seq 1 30); do
  status=$(curl -fsS "$api/v1/expense-documents/$id" -H "X-Tenant-ID: $tenant" | jq -r .status)
  [[ $status == processed || $status == failed ]] && break
  sleep 1
done
curl -fsS "$api/v1/expense-documents/$id" -H "X-Tenant-ID: $tenant" | jq '{id, kind, status, failure_reason, vendor: .extraction.vendor, total: .extraction.total, date: .extraction.document_date, category: .classification.category, vendor_normalized: .classification.vendor_normalized, anomalies, prompt: .classification.prompt_version}'

[[ $status == processed ]]
