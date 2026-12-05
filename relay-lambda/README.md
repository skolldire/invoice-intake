# relay-lambda

[main.go](main.go) registers a Go Lambda handler for a scheduled EventBridge event. Each invocation dispatches pending outbox events and reconciles the registry to recover lost signals. This module owns [the sweep](internal/adapter/relay/relay.go) and its [DynamoDB store](internal/adapter/dynamo/store.go). It uses go-engine's durable outbox to handle DynamoDB dispatch and acknowledgements. A failed publication stays pending for a later invocation.

Build from the workspace root with `GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o /tmp/relay-bootstrap ./relay-lambda`. The deployment ZIP uses the name `bootstrap` and contains `config/`. The production template schedules the function every minute by default. Compose runs the same relay operations in a local loop because the emulator version tested cannot execute the Go Lambda runtime.

See the [workspace README](../README.md) for packaging and configuration.
