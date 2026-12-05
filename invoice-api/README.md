# invoice-api

[main.go](main.go) starts the HTTP server using this module’s [HTTP setup](internal/app/app.go). It serves reservations, upload confirmations, and document and report queries. Clients upload document bytes directly to S3. Confirmation writes the queued state and outbox event in the same DynamoDB transaction.

Build from this directory with `go build .` or from the workspace root with `go build -o /tmp/invoice-api ./invoice-api`. The [module configuration](config/) controls only HTTP, upload verification, queries and local provisioning. Docker Compose provisions the AWS Emulator resources before the relay and worker start. Production runs this module as a private Fargate service behind JWT-authenticated API Gateway.

See the [workspace README](../README.md) for credentials, configuration, and a sample document upload.
