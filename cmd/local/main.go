// Command local runs the API, the relay and the polling worker in one process,
// sharing the provisional in-memory persistence. S3 and SQS come from the AWS
// Emulator; see README "Run locally".
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/skolldire/invoice-intake/internal/app"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	a, err := app.Load(ctx)
	if err == nil {
		err = app.Run(ctx, a.Serve, a.RunRelay, a.Work)
	}
	if err != nil {
		slog.Error("local stack stopped", "error", err)
		os.Exit(1)
	}
}
