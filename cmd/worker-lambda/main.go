// Command worker-lambda consumes invoice.queued from SQS as a Lambda function.
// It shares the handler and the use case with cmd/worker; only the transport differs.
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/skolldire/go-engine/aws/lambdaevents"
	"github.com/skolldire/invoice-intake/internal/app"
)

func main() {
	a, err := app.Load(context.Background())
	if err != nil {
		slog.Error("worker-lambda init failed", "error", err)
		os.Exit(1)
	}
	h, err := a.Handler()
	if err != nil {
		slog.Error("worker-lambda init failed", "error", err)
		os.Exit(1)
	}
	lambda.Start(lambdaevents.SQS(h.Handle, a.LambdaOptions()))
}
