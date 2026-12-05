package app

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/skolldire/invoice-intake/worker-lambda/internal/config"
)

// Main loads the shared dependencies and runs one executable.
func Main(run func(*App, context.Context) error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := config.Load(ctx, os.LookupEnv)
	if err == nil {
		var instance *App
		instance, err = New(ctx, cfg)
		if err == nil {
			instance.Log.InfoContext(ctx, "starting", "environment", cfg.Environment)
			err = run(instance, ctx)
		}
	}
	if err != nil {
		slog.Error("worker-lambda stopped", "error", err)
		os.Exit(1)
	}
}
