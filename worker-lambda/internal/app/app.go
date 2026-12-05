package app

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/skolldire/go-engine/aws/bedrock"
	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/durable"
	"github.com/skolldire/go-engine/aws/lambdaevents"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/aws/storage"
	"github.com/skolldire/go-engine/aws/table"
	awstextract "github.com/skolldire/go-engine/aws/textract"
	engllm "github.com/skolldire/go-engine/llm"
	llmbedrock "github.com/skolldire/go-engine/llm/bedrock"
	"github.com/skolldire/go-engine/llm/openai"
	"github.com/skolldire/go-engine/logging"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/dynamo"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/event"
	llmadapter "github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/llm"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/s3"
	sqsadapter "github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/sqs"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/textract"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/port"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/usecase"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/config"
)

type App struct {
	Cfg     config.Config
	Log     *slog.Logger
	session *core.Session
	objects *s3.Store
	queue   *queue.Client
	dlq     *queue.Client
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
	q, err := queue.New(session, cfg.Queue, queue.Dependencies{})
	if err != nil {
		return nil, err
	}
	dlq, err := queue.New(session, cfg.DeadLetterQueue, queue.Dependencies{})
	if err != nil {
		return nil, err
	}
	a := &App{Cfg: cfg, Log: log, session: session, objects: s3.New(bucket), queue: q, dlq: dlq, now: time.Now}
	records, err := table.New[durable.Record](session, cfg.Table, table.Dependencies{})
	if err != nil {
		return nil, err
	}
	if a.store, err = dynamo.New(records); err != nil {
		return nil, err
	}
	return a, nil
}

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
	uc := usecase.NewProcessDocument(a.store, a.objects, ext, cls, usecase.ProcessConfig{MaxAttempts: p.MaxAttempts, MaxExtraction: p.MaxExtraction,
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

type sqsInvocation func(context.Context, events.SQSEvent) (events.SQSEventResponse, error)

func (a *App) LambdaHandler() (sqsInvocation, error) {
	h, err := a.Handler()
	if err != nil {
		return nil, err
	}
	cfg := lambdaevents.DefaultConfig()
	cfg.DeadlineMargin = a.Cfg.Worker.LambdaMargin
	cfg.Dependencies.DeadLetter = sqsadapter.LambdaDeadLetter(a.dlq, a.Log)
	handle := func(ctx context.Context, message queue.Message[event.DocumentQueued]) error {
		ctx, cancel := context.WithTimeout(ctx, a.Cfg.Worker.MessageTimeout)
		defer cancel()
		return h.Handle(ctx, message)
	}
	return lambdaevents.SQS(handle, lambdaevents.SQSOptions{Config: cfg}), nil
}
