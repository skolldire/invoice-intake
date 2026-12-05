package app

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/durable"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/go-engine/logging"
	"github.com/skolldire/invoice-intake/relay-lambda/internal/adapter/dynamo"
	"github.com/skolldire/invoice-intake/relay-lambda/internal/adapter/relay"
	sqsadapter "github.com/skolldire/invoice-intake/relay-lambda/internal/adapter/sqs"
	"github.com/skolldire/invoice-intake/relay-lambda/internal/config"
)

type App struct {
	Cfg   config.Config
	Log   *slog.Logger
	relay *relay.Relay
}

func New(ctx context.Context, cfg config.Config) (*App, error) {
	log, err := logging.New(cfg.Logging, logging.Dependencies{Output: os.Stdout})
	if err != nil {
		return nil, err
	}
	session, err := core.Load(ctx, cfg.AWS)
	if err != nil {
		return nil, err
	}
	records, err := table.New[durable.Record](session, cfg.Table, table.Dependencies{})
	if err != nil {
		return nil, err
	}
	store, err := dynamo.New(records)
	if err != nil {
		return nil, err
	}
	q, err := queue.New(session, cfg.Queue, queue.Dependencies{})
	if err != nil {
		return nil, err
	}
	return &App{Cfg: cfg, Log: log, relay: relay.New(store, sqsadapter.Publisher(q), cfg.Relay, time.Now, log)}, nil
}
func (a *App) Relay() *relay.Relay                { return a.relay }
func (a *App) RunRelay(ctx context.Context) error { return a.relay.Run(ctx) }
