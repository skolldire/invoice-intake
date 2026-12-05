package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/durable"
	"github.com/skolldire/go-engine/aws/storage"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/go-engine/health"
	"github.com/skolldire/go-engine/logging"
	"github.com/skolldire/go-engine/router"
	"github.com/skolldire/go-engine/router/operations"
	"github.com/skolldire/invoice-intake/invoice-api/internal/adapter/dynamo"
	httpadapter "github.com/skolldire/invoice-intake/invoice-api/internal/adapter/http"
	"github.com/skolldire/invoice-intake/invoice-api/internal/adapter/listing"
	"github.com/skolldire/invoice-intake/invoice-api/internal/adapter/s3"
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/usecase"
	"github.com/skolldire/invoice-intake/invoice-api/internal/config"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
)

type App struct {
	Cfg     config.Config
	Log     *slog.Logger
	session *core.Session
	objects *s3.Store
	store   *dynamo.Store
	now     func() time.Time
}

func New(ctx context.Context, cfg config.Config) (*App, error) {
	log, err := logging.New(cfg.Logging, logging.Dependencies{Output: os.Stdout, Attrs: []slog.Attr{slog.String("service", "invoice-intake")}})
	if err != nil {
		return nil, err
	}
	session, err := core.Load(ctx, cfg.AWS)
	if err != nil {
		return nil, err
	}
	bucket, err := storage.New(session, cfg.Storage, storage.Dependencies{})
	if err != nil {
		return nil, err
	}
	a := &App{Cfg: cfg, Log: log, session: session, objects: s3.New(bucket, cfg.Storage.Bucket, time.Now), now: time.Now}
	records, err := table.New[durable.Record](session, cfg.Table, table.Dependencies{})
	if err != nil {
		return nil, err
	}
	views, err := table.New[dynamo.ListingItem](session, cfg.Table, table.Dependencies{})
	if err != nil {
		return nil, err
	}
	if a.store, err = dynamo.New(records, views); err != nil {
		return nil, err
	}
	if cfg.Provision {
		if err := a.provision(ctx); err != nil {
			return nil, err
		}
	}
	return a, nil
}

func newID() document.ID {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return document.ID(hex.EncodeToString(b))
}

func (a *App) query() listing.Query {
	return listing.Query{Walker: listing.Walker{Pager: a.store, MaxReads: a.Cfg.Listing.MaxIndexPages}, Totals: a.store}
}

func (a *App) API() (http.Handler, http.Handler, error) {
	uc := httpadapter.UseCases{
		Request: usecase.NewRequestUpload(a.store, a.objects, usecase.UploadConfig{MaxBytes: a.Cfg.Upload.MaxBytes, URLTTL: a.Cfg.Upload.URLTTL}, a.now, newID),
		Confirm: usecase.NewConfirmUpload(a.store, a.objects, a.now),
		Get:     usecase.NewGetDocument(a.store),
		List:    usecase.NewListDocuments(a.query()),
		Report:  usecase.NewMonthlyReport(a.query()),
	}
	api, err := httpadapter.NewHandler(uc, a.Cfg.HTTP, a.now, a.Log)
	if err != nil {
		return nil, nil, err
	}
	reg, err := health.New(health.DefaultConfig())
	if err != nil {
		return nil, nil, err
	}
	for name, check := range map[string]health.CheckerFunc{"bucket_versioning": a.objects.CheckVersioning, "store": a.store.Ping} {
		if err := reg.Register(name, check); err != nil {
			return nil, nil, err
		}
	}
	opsCfg := operations.DefaultConfig()
	opsCfg.Health = true
	ops, err := operations.New(opsCfg, operations.Dependencies{Health: reg})
	return api, ops, err
}

func Run(ctx context.Context, tasks ...func(context.Context) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	errs := make(chan error, len(tasks))
	for _, task := range tasks {
		go func() {
			err := task(ctx)
			if err != nil {
				cancel(err)
			}
			errs <- err
		}()
	}
	var all []error
	for range tasks {
		all = append(all, <-errs)
	}
	return errors.Join(all...)
}

func (a *App) Serve(ctx context.Context) error {
	api, ops, err := a.API()
	if err != nil {
		return err
	}
	a.Log.Info("api listening", "addr", a.Cfg.Server.Listen, "operations", a.Cfg.Operations.Listen)
	return Run(ctx,
		func(ctx context.Context) error { return router.Serve(ctx, a.Cfg.Server, api) },
		func(ctx context.Context) error { return router.Serve(ctx, a.Cfg.Operations, ops) })
}
