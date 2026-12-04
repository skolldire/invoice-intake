// Package app assembles adapters and use cases for every composition root.
// AWS and go-engine types stay here and in the adapters.
package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/skolldire/go-engine/aws/bedrock"
	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/durable"
	"github.com/skolldire/go-engine/aws/lambdaevents"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/aws/storage"
	"github.com/skolldire/go-engine/aws/table"
	awstextract "github.com/skolldire/go-engine/aws/textract"
	"github.com/skolldire/go-engine/health"
	engllm "github.com/skolldire/go-engine/llm"
	llmbedrock "github.com/skolldire/go-engine/llm/bedrock"
	"github.com/skolldire/go-engine/llm/openai"
	"github.com/skolldire/go-engine/logging"
	"github.com/skolldire/go-engine/router"
	"github.com/skolldire/go-engine/router/operations"
	"github.com/skolldire/invoice-intake/internal/adapter/dynamo"
	httpadapter "github.com/skolldire/invoice-intake/internal/adapter/http"
	"github.com/skolldire/invoice-intake/internal/adapter/listing"
	llmadapter "github.com/skolldire/invoice-intake/internal/adapter/llm"
	"github.com/skolldire/invoice-intake/internal/adapter/memory"
	"github.com/skolldire/invoice-intake/internal/adapter/relay"
	"github.com/skolldire/invoice-intake/internal/adapter/s3"
	sqsadapter "github.com/skolldire/invoice-intake/internal/adapter/sqs"
	"github.com/skolldire/invoice-intake/internal/adapter/textract"
	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/application/usecase"
	"github.com/skolldire/invoice-intake/internal/config"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

// store is everything persistence provides.
type store interface {
	port.InvoiceReservations
	port.InvoiceStore
	listing.Pager
	listing.Totals
	relay.Store
	Ping(context.Context) error
}

// App holds the shared dependencies of one process.
type App struct {
	Cfg     config.Config
	Log     *slog.Logger
	session *core.Session
	objects *s3.Store
	queue   *queue.Client
	dlq     *queue.Client
	store   store
	now     func() time.Time
}

// New loads the session and the adapters the configuration selects.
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
	q, err := queue.New(session, cfg.Queue, queue.Dependencies{})
	if err != nil {
		return nil, err
	}
	dlq, err := queue.New(session, cfg.DeadLetterQueue, queue.Dependencies{})
	if err != nil {
		return nil, err
	}
	a := &App{Cfg: cfg, Log: log, session: session, objects: s3.New(bucket, cfg.Storage.Bucket, time.Now), queue: q, dlq: dlq, now: time.Now}
	switch cfg.Persistence {
	case config.Memory:
		a.store = memory.New()
		log.Warn("persistence is in memory: state lives in this process only")
	case config.DynamoDB:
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
		log.Warn("dynamodb persistence cannot reserve invoices until go-engine publishes durable.Create and extra transaction rows")
	}
	if cfg.Provision {
		if err := a.provision(ctx); err != nil {
			return nil, err
		}
	}
	return a, nil
}

func newID() invoice.ID {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return invoice.ID(hex.EncodeToString(b))
}

func (a *App) query() listing.Query {
	return listing.Query{Walker: listing.Walker{Pager: a.store, MaxReads: a.Cfg.Listing.MaxIndexPages}, Totals: a.store}
}

// API returns the public handler and the operations handler (/live, /ready).
// Readiness fails while the bucket is not versioned or the store is unreachable.
func (a *App) API() (http.Handler, http.Handler, error) {
	uc := httpadapter.UseCases{
		Request: usecase.NewRequestUpload(a.store, a.objects, usecase.UploadConfig{MaxBytes: a.Cfg.Upload.MaxBytes, URLTTL: a.Cfg.Upload.URLTTL}, a.now, newID),
		Confirm: usecase.NewConfirmUpload(a.store, a.objects, a.now),
		Get:     usecase.NewGetInvoice(a.store),
		List:    usecase.NewListInvoices(a.query()),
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

// Relay returns the outbox relay publishing to the main queue.
func (a *App) Relay() *relay.Relay {
	return relay.New(a.store, sqsadapter.Publisher(a.queue), a.Cfg.Relay, a.now, a.Log)
}

// Handler returns the delivery handler shared by polling and Lambda.
func (a *App) Handler() (sqsadapter.Handler, error) {
	ext, err := a.extractor(a.session)
	if err != nil {
		return sqsadapter.Handler{}, err
	}
	cls, err := a.classifier(a.session)
	if err != nil {
		return sqsadapter.Handler{}, err
	}
	p := a.Cfg.Process
	uc := usecase.NewProcessInvoice(a.store, a.objects, ext, cls, usecase.ProcessConfig{MaxAttempts: p.MaxAttempts, MaxExtraction: p.MaxExtraction,
		MaxThrottleWait: p.MaxThrottleWait, ClassifyReserve: p.ClassifyReserve}, a.now)
	return sqsadapter.NewHandler(uc), nil
}

func (a *App) extractor(session *core.Session) (port.Extractor, error) {
	switch a.Cfg.Extractor.Backend {
	case "fake":
		read := func(ctx context.Context, key, version string) ([]byte, error) {
			return a.objects.Head(ctx, key, version, 4096)
		}
		return textract.New(&textract.FakeAPI{Read: read, PendingPolls: a.Cfg.Extractor.PendingPolls}, a.Cfg.Extractor.Textract), nil
	case "textract":
		c, err := awstextract.New(session, awstextract.Config{Bucket: a.Cfg.Storage.Bucket})
		if err != nil {
			return nil, err
		}
		return textract.New(c, a.Cfg.Extractor.Textract), nil
	}
	return nil, fmt.Errorf("unknown extractor backend %q", a.Cfg.Extractor.Backend)
}

func (a *App) classifier(session *core.Session) (port.Classifier, error) {
	var provider engllm.StructuredProvider
	switch a.Cfg.Classifier.Provider {
	case "fake":
		provider = llmadapter.RulesProvider{}
	case "openai":
		c, err := openai.New(a.Cfg.Classifier.OpenAI, openai.Dependencies{})
		if err != nil {
			return nil, err
		}
		provider = c
	case "bedrock":
		raw, err := bedrock.New(session, a.Cfg.Classifier.Bedrock)
		if err != nil {
			return nil, err
		}
		c, err := llmbedrock.New(raw)
		if err != nil {
			return nil, err
		}
		provider = c
	default:
		return nil, fmt.Errorf("unknown classifier provider %q", a.Cfg.Classifier.Provider)
	}
	return llmadapter.New(provider, a.Cfg.Classifier.LLM), nil
}

// ConsumeOptions configures polling; permanent failures go to the DLQ.
func (a *App) ConsumeOptions() queue.ConsumeOptions {
	o := queue.DefaultConsumeOptions()
	w := a.Cfg.Worker
	o.Workers, o.Poll, o.Visibility, o.MessageTimeout, o.RetryBase, o.RetryMax = w.Workers, w.Poll, w.Visibility, w.MessageTimeout, w.RetryBase, w.RetryMax
	o.DeadLetter = sqsadapter.DeadLetter(a.dlq, a.Log)
	o.OnHandlerError = func(err error) {
		if !errors.Is(err, port.ErrExtractionPending) {
			a.Log.Warn("delivery failed; it will be redelivered", "error", err)
		}
	}
	return o
}

// LambdaOptions configures the Lambda adapter with the same DLQ policy.
func (a *App) LambdaOptions() lambdaevents.SQSOptions {
	c := lambdaevents.DefaultConfig()
	c.DeadlineMargin = a.Cfg.Worker.LambdaMargin
	c.Dependencies.DeadLetter = sqsadapter.LambdaDeadLetter(a.dlq, a.Log)
	return lambdaevents.SQSOptions{Config: c}
}

// Run starts every task and returns when ctx ends or the first task fails,
// after the others have stopped.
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

// Load reads the configuration from the environment and builds the application.
func Load(ctx context.Context) (*App, error) {
	cfg, err := config.Load(ctx, os.LookupEnv)
	if err != nil {
		return nil, err
	}
	return New(ctx, cfg)
}

// Start runs the configured roles until ctx ends. worker-lambda hands the
// process to the Lambda runtime; the other roles run side by side.
func (a *App) Start(ctx context.Context) error {
	a.Log.InfoContext(ctx, "starting", "environment", a.Cfg.Environment, "roles", a.Cfg.Roles, "persistence", a.Cfg.Persistence)
	if slices.Contains(a.Cfg.Roles, config.RoleWorkerLambda) {
		h, err := a.Handler()
		if err != nil {
			return err
		}
		lambda.Start(lambdaevents.SQS(h.Handle, a.LambdaOptions()))
		return nil
	}
	roles := map[string]func(context.Context) error{config.RoleAPI: a.Serve, config.RoleRelay: a.RunRelay, config.RoleWorker: a.Work}
	var tasks []func(context.Context) error
	for _, r := range a.Cfg.Roles {
		tasks = append(tasks, roles[r])
	}
	return Run(ctx, tasks...)
}

// Serve runs the API and the operations listeners.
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

// Work consumes the main queue by polling.
func (a *App) Work(ctx context.Context) error {
	h, err := a.Handler()
	if err != nil {
		return err
	}
	a.Log.Info("worker polling", "queue", a.Cfg.Queue.Name)
	return queue.ConsumeJSON(ctx, a.queue, h.Handle, a.ConsumeOptions())
}

// RunRelay dispatches the outbox until ctx ends.
func (a *App) RunRelay(ctx context.Context) error {
	a.Log.Info("relay running")
	return a.Relay().Run(ctx)
}
