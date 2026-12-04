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
