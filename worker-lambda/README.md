# worker-lambda

[main.go](main.go) starts the Lambda runtime with this module’s [SQS handler setup](internal/app/app.go). The go-engine `lambdaevents.SQS` adapter decodes queue messages and implements partial batch responses. The application handler verifies the event, extracts the confirmed S3 version with Textract, classifies the data, and commits the result and totals once per logical event.

Build from the workspace root with `GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o /tmp/worker-bootstrap ./worker-lambda`. The deployment ZIP uses the name `bootstrap` and contains `config/`. The production event source mapping delivers messages directly from SQS. Compose uses the same handler with a local adapter that emulates the SQS-to-Lambda delivery.

See the [workspace README](../README.md) for packaging and configuration.
