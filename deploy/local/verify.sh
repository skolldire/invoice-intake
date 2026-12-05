#!/usr/bin/env bash
# Run the integration suite against the official AWS Emulator with SigV4 enabled.
set -euo pipefail
cd "$(dirname "$0")/../.."

if [[ -z ${GO_ENGINE_AWS_EMULATOR_ENDPOINT:-} ]]; then
  docker compose up -d --wait aws-emulator
  mkdir -p .local
  umask 077
  docker compose cp aws-emulator:/home/emulator/.aws/emulator/9297/ca.pem .local/ca.pem
  docker compose cp aws-emulator:/home/emulator/.aws/emulator/9297/emulator_credentials .local/emulator_credentials
  export GO_ENGINE_AWS_EMULATOR_ENDPOINT=https://127.0.0.1:9297
  export AWS_CA_BUNDLE="$PWD/.local/ca.pem"
  export AWS_SHARED_CREDENTIALS_FILE="$PWD/.local/emulator_credentials"
  unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE AWS_DEFAULT_PROFILE
fi

: "${AWS_CA_BUNDLE:?Set AWS_CA_BUNDLE to the emulator CA}"
export AWS_REGION=us-east-1 GOWORK="$PWD/go.work"
modules=(./invoice-api/... ./relay-lambda/... ./worker-lambda/...)
go build "${modules[@]}"
go test -race -count=1 "${modules[@]}"
go vet "${modules[@]}"
