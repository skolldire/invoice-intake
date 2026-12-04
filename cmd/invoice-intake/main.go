// Command invoice-intake is the only entry point. INVOICE_INTAKE_ENV selects the
// configuration (deploy/config/base.yaml + <env>.yaml + INVOICE_INTAKE_*), and
// its roles decide what this process runs: api, relay, worker, or worker-lambda.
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
		err = a.Start(ctx)
	}
	if err != nil {
		slog.Error("invoice-intake stopped", "error", err)
		os.Exit(1)
	}
}
