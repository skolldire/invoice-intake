package main

import (
	"context"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda"
	"github.com/skolldire/invoice-intake/relay-lambda/internal/app"
)

func main() {
	app.Main(run)
}

func run(a *app.App, ctx context.Context) error {
	if a.Cfg.Environment == "local" {
		return a.RunRelay(ctx)
	}
	relay := a.Relay()
	lambda.Start(func(ctx context.Context, _ events.CloudWatchEvent) error {
		ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
		defer cancel()
		return relay.Tick(ctx)
	})
	return nil
}
