package main

import (
	"context"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/app"
)

func main() {
	app.Main(run)
}

func run(a *app.App, ctx context.Context) error {
	handle, err := a.LambdaHandler()
	if err != nil {
		return err
	}
	if a.Cfg.Environment == "local" {
		return a.ConsumeLocal(ctx, handle)
	}
	lambda.Start(handle)
	return nil
}
