#!/usr/bin/env bash
# Starts the AWS Emulator, creates the local resources and writes the SDK
# variables to .local/env. Usage:  ./deploy/local/emulator.sh && source .local/env
# Override the image with AWS_EMULATOR_IMAGE (default: go-engine-aws-emulator:latest).
set -euo pipefail

name=invoice-intake-emulator
image=${AWS_EMULATOR_IMAGE:-go-engine-aws-emulator:latest}
port=9297
state_dir=${INVOICE_INTAKE_STATE:-$PWD/.local}
mkdir -p "$state_dir"

if ! docker ps --format '{{.Names}}' | grep -qx "$name"; then
  docker rm -f "$name" >/dev/null 2>&1 || true
  # Bind 0.0.0.0 inside the container; the host port is published on loopback only.
  docker run -d --name "$name" -p 127.0.0.1:$port:$port "$image" --bind 0.0.0.0 --port $port --telemetry off --auth off >/dev/null
fi

for _ in $(seq 1 30); do
  docker cp "$name:/home/emulator/.aws/emulator/$port/ca.pem" "$state_dir/ca.pem" >/dev/null 2>&1 && \
    curl -sf --cacert "$state_dir/ca.pem" "https://127.0.0.1:$port/__admin/health" >/dev/null && break
  sleep 1
done

cat > "$state_dir/env" <<ENV
export AWS_CA_BUNDLE="$state_dir/ca.pem"
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1
export GO_ENGINE_AWS_EMULATOR_ENDPOINT="https://127.0.0.1:$port"
ENV
# shellcheck source=/dev/null
source "$state_dir/env"

GOWORK=off go run ./deploy/local/bootstrap
echo "AWS Emulator ready at $GO_ENGINE_AWS_EMULATOR_ENDPOINT. Run: source $state_dir/env"
