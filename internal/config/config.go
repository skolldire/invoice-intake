package config

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/skolldire/go-engine/aws/bedrock"
	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/aws/storage"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/go-engine/config"
	"github.com/skolldire/go-engine/config/env"
	"github.com/skolldire/go-engine/config/viper"
	"github.com/skolldire/go-engine/engine"
	"github.com/skolldire/go-engine/llm/openai"
	"github.com/skolldire/go-engine/logging"
	"github.com/skolldire/go-engine/router"
	httpadapter "github.com/skolldire/invoice-intake/internal/adapter/http"
	llmadapter "github.com/skolldire/invoice-intake/internal/adapter/llm"
	"github.com/skolldire/invoice-intake/internal/adapter/relay"
	"github.com/skolldire/invoice-intake/internal/adapter/textract"
)

const (
	Memory = "memory"

	DynamoDB = "dynamodb"
)

type Config struct {
	Environment string `mapstructure:"-"`

	Roles []string `mapstructure:"roles"`

	Provision       bool                `mapstructure:"provision"`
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

type Upload struct {
	MaxBytes int64         `mapstructure:"max_bytes"`
	URLTTL   time.Duration `mapstructure:"url_ttl"`
}

type Process struct {
	MaxAttempts     int           `mapstructure:"max_attempts"`
	MaxExtraction   time.Duration `mapstructure:"max_extraction"`
	MaxThrottleWait time.Duration `mapstructure:"max_throttle_wait"`
	ClassifyReserve time.Duration `mapstructure:"classify_reserve"`
}

type Extractor struct {
	Backend      string          `mapstructure:"backend"`
	PendingPolls int             `mapstructure:"pending_polls"`
	Textract     textract.Config `mapstructure:"textract"`
}

type Classifier struct {
	Provider string            `mapstructure:"provider"`
	LLM      llmadapter.Config `mapstructure:"llm"`
	OpenAI   openai.Config     `mapstructure:"openai"`
	Bedrock  bedrock.Config    `mapstructure:"bedrock"`
}

type Worker struct {
	Workers int `mapstructure:"workers"`

	Poll           time.Duration `mapstructure:"poll"`
	Visibility     time.Duration `mapstructure:"visibility"`
	MessageTimeout time.Duration `mapstructure:"message_timeout"`
	RetryBase      time.Duration `mapstructure:"retry_base"`
	RetryMax       time.Duration `mapstructure:"retry_max"`
	LambdaMargin   time.Duration `mapstructure:"lambda_deadline_margin"`
}

type Listing struct {
	MaxIndexPages int `mapstructure:"max_index_pages"`
}

const (
	RoleAPI          = "api"
	RoleRelay        = "relay"
	RoleWorker       = "worker"
	RoleWorkerLambda = "worker-lambda"
)

const EnvPrefix = "INVOICE_INTAKE_"

var envName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)

func Load(ctx context.Context, lookup func(string) (string, bool)) (Config, error) {
	name, _ := lookup(EnvPrefix + "ENV")
	if !envName.MatchString(name) {
		return Config{}, fmt.Errorf("config: set %sENV to the environment name, for example local", EnvPrefix)
	}
	dir, ok := lookup(EnvPrefix + "CONFIG_DIR")
	if !ok || dir == "" {
		dir = "deploy/config"
	}
	files, err := viper.New(viper.Config{Files: []string{"base.yaml", name + ".yaml"}, MaxBytes: 1 << 20, Required: true}, viper.Dependencies{FS: os.DirFS(dir)})
	if err != nil {
		return Config{}, err
	}
	overrides, err := env.New(env.Config{Bindings: Bindings()}, env.Dependencies{Env: lookup})
	if err != nil {
		return Config{}, err
	}
	resolver, err := env.Resolver(lookup)
	if err != nil {
		return Config{}, err
	}
	snap, err := engine.Load(ctx, engine.DefaultConfig(), engine.Dependencies{Sources: []config.Source{files, overrides}, Resolver: resolver})
	if err != nil {
		return Config{}, err
	}
	var c Config
	if err := snap.Decode("", &c); err != nil {
		return Config{}, err
	}
	c.Environment = name
	return c, c.validate()
}

func (c Config) validate() error {
	if c.Persistence != Memory && c.Persistence != DynamoDB {
		return fmt.Errorf("config: persistence must be %q or %q", Memory, DynamoDB)
	}
	if len(c.Roles) == 0 {
		return errors.New("config: roles must list at least one of api, relay, worker, worker-lambda")
	}
	for _, r := range c.Roles {
		if !slices.Contains([]string{RoleAPI, RoleRelay, RoleWorker, RoleWorkerLambda}, r) {
			return fmt.Errorf("config: unknown role %q", r)
		}
	}
	if slices.Contains(c.Roles, RoleWorkerLambda) && len(c.Roles) > 1 {
		return errors.New("config: worker-lambda owns the process and runs alone")
	}

	if c.Persistence == Memory && !(slices.Contains(c.Roles, RoleAPI) && slices.Contains(c.Roles, RoleRelay) && slices.Contains(c.Roles, RoleWorker)) {
		return errors.New("config: memory persistence requires roles api, relay and worker in one process")
	}
	return nil
}

func Bindings() map[string]string {
	out := map[string]string{}
	var walk func(t reflect.Type, prefix string)
	walk = func(t reflect.Type, prefix string) {
		for f := range t.Fields() {
			tag, _, _ := strings.Cut(f.Tag.Get("mapstructure"), ",")
			if tag == "-" || !f.IsExported() {
				continue
			}
			if tag == "" {
				tag = strings.ToLower(f.Name)
			}
			path := prefix + tag
			if f.Type.Kind() == reflect.Struct {
				walk(f.Type, path+".")
				continue
			}
			if f.Type.Kind() == reflect.Slice {
				continue
			}
			out[path] = EnvPrefix + strings.ToUpper(strings.ReplaceAll(path, ".", "_"))
		}
	}
	walk(reflect.TypeFor[Config](), "")
	return out
}
