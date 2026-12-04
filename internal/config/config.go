// Package config loads the YAML configuration of every process.
package config

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/skolldire/go-engine/aws/bedrock"
	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/aws/storage"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/go-engine/config"
	"github.com/skolldire/go-engine/config/yaml"
	"github.com/skolldire/go-engine/engine"
	"github.com/skolldire/go-engine/llm/openai"
	"github.com/skolldire/go-engine/logging"
	"github.com/skolldire/go-engine/router"
	httpadapter "github.com/skolldire/invoice-intake/internal/adapter/http"
	llmadapter "github.com/skolldire/invoice-intake/internal/adapter/llm"
	"github.com/skolldire/invoice-intake/internal/adapter/relay"
	"github.com/skolldire/invoice-intake/internal/adapter/textract"
)

// Persistence backends.
const (
	// Memory is the provisional in-process store; api, relay and worker must share one process.
	Memory = "memory"
	// DynamoDB is the target store; reservations and transaction rows await go-engine.
	DynamoDB = "dynamodb"
)

// Config is the whole application configuration.
type Config struct {
	Persistence     string              `mapstructure:"persistence"`
	AWS             core.Config         `mapstructure:"aws"`
	Table           table.Config        `mapstructure:"table"`
	Storage         storage.Config      `mapstructure:"storage"`
	Queue           queue.Config        `mapstructure:"queue"`
	DeadLetterQueue queue.Config        `mapstructure:"dead_letter_queue"`
	Upload          Upload              `mapstructure:"upload"`
	Process         Process             `mapstructure:"process"`
	Extractor       Extractor           `mapstructure:"extractor"`
	Classifier      Classifier          `mapstructure:"classifier"`
	Worker          Worker              `mapstructure:"worker"`
	Relay           relay.Config        `mapstructure:"relay"`
	HTTP            httpadapter.Config  `mapstructure:"http"`
	Server          router.ServerConfig `mapstructure:"server"`
	Operations      router.ServerConfig `mapstructure:"operations"`
	Listing         Listing             `mapstructure:"listing"`
	Logging         logging.Config      `mapstructure:"logging"`
}

// Upload bounds direct uploads.
type Upload struct {
	MaxBytes int64         `mapstructure:"max_bytes"`
	URLTTL   time.Duration `mapstructure:"url_ttl"`
}

// Process bounds the worker's extraction and throttling waits.
type Process struct {
	MaxAttempts     int           `mapstructure:"max_attempts"`
	MaxExtraction   time.Duration `mapstructure:"max_extraction"`
	MaxThrottleWait time.Duration `mapstructure:"max_throttle_wait"`
	ClassifyReserve time.Duration `mapstructure:"classify_reserve"`
}

// Extractor selects the asynchronous Textract backend.
type Extractor struct {
	// Backend is "fake" (local fixtures) or "textract".
	Backend      string          `mapstructure:"backend"`
	PendingPolls int             `mapstructure:"pending_polls"`
	Textract     textract.Config `mapstructure:"textract"`
}

// Classifier selects the model provider.
type Classifier struct {
	// Provider is "fake" (local rules), "openai" (any OpenAI-compatible endpoint, such as Ollama) or "bedrock".
	Provider string            `mapstructure:"provider"`
	LLM      llmadapter.Config `mapstructure:"llm"`
	OpenAI   openai.Config     `mapstructure:"openai"`
	Bedrock  bedrock.Config    `mapstructure:"bedrock"`
}

// Worker configures SQS consumption, shared by polling and Lambda where it applies.
type Worker struct {
	Workers int `mapstructure:"workers"`
	// Poll is the SQS long-poll wait; it must stay below aws.timeout.
	Poll           time.Duration `mapstructure:"poll"`
	Visibility     time.Duration `mapstructure:"visibility"`
	MessageTimeout time.Duration `mapstructure:"message_timeout"`
	RetryBase      time.Duration `mapstructure:"retry_base"`
	RetryMax       time.Duration `mapstructure:"retry_max"`
	LambdaMargin   time.Duration `mapstructure:"lambda_deadline_margin"`
}

// Listing bounds the index reads of one listing request.
type Listing struct {
	MaxIndexPages int `mapstructure:"max_index_pages"`
}

// Path returns the configuration file from INVOICE_INTAKE_CONFIG or the local default.
func Path() string {
	if p := os.Getenv("INVOICE_INTAKE_CONFIG"); p != "" {
		return p
	}
	return "deploy/local/config.yaml"
}

// Load reads and strictly decodes a YAML file.
func Load(ctx context.Context, path string) (Config, error) {
	src, err := yaml.New(yaml.Config{Path: filepath.Base(path), MaxBytes: 1 << 20, Required: true}, yaml.Dependencies{FS: os.DirFS(filepath.Dir(path))})
	if err != nil {
		return Config{}, err
	}
	snap, err := engine.Load(ctx, engine.DefaultConfig(), engine.Dependencies{Sources: []config.Source{src}})
	if err != nil {
		return Config{}, err
	}
	var c Config
	if err := snap.Decode("", &c); err != nil {
		return Config{}, err
	}
	if c.Persistence != Memory && c.Persistence != DynamoDB {
		return Config{}, fmt.Errorf("config: persistence must be %q or %q", Memory, DynamoDB)
	}
	return c, nil
}
