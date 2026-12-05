package config

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"strings"
	"time"

	"github.com/skolldire/go-engine/aws/bedrock"
	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/aws/storage"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/go-engine/config"
	"github.com/skolldire/go-engine/config/env"
	yamlsource "github.com/skolldire/go-engine/config/yaml"
	"github.com/skolldire/go-engine/llm/openai"
	"github.com/skolldire/go-engine/logging"
	llmadapter "github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/llm"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/textract"
)

type Config struct {
	Environment string `mapstructure:"-"`

	AWS             core.Config    `mapstructure:"aws"`
	Table           table.Config   `mapstructure:"table"`
	Storage         storage.Config `mapstructure:"storage"`
	Queue           queue.Config   `mapstructure:"queue"`
	DeadLetterQueue queue.Config   `mapstructure:"dead_letter_queue"`
	Process         Process        `mapstructure:"process"`
	Extractor       Extractor      `mapstructure:"extractor"`
	Classifier      Classifier     `mapstructure:"classifier"`
	Worker          Worker         `mapstructure:"worker"`
	Logging         logging.Config `mapstructure:"logging"`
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

const EnvPrefix = "INVOICE_INTAKE_"

var envName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)

func Load(ctx context.Context, lookup func(string) (string, bool)) (Config, error) {
	name, _ := lookup(EnvPrefix + "ENV")
	if !envName.MatchString(name) {
		return Config{}, fmt.Errorf("config: set %sENV to the environment name, for example local", EnvPrefix)
	}
	dir, ok := lookup(EnvPrefix + "CONFIG_DIR")
	if !ok || dir == "" {
		dir = "config"
	}
	var sources []config.Source
	for _, path := range []string{"base.yaml", name + ".yaml"} {
		yamlConfig := yamlsource.DefaultConfig()
		yamlConfig.Path = path
		source, err := yamlsource.New(yamlConfig, yamlsource.Dependencies{FS: os.DirFS(dir)})
		if err != nil {
			return Config{}, err
		}
		sources = append(sources, source)
	}
	overrides, err := env.New(env.Config{Bindings: Bindings()}, env.Dependencies{Env: lookup})
	if err != nil {
		return Config{}, err
	}
	resolver, err := env.Resolver(lookup)
	if err != nil {
		return Config{}, err
	}
	loader, err := config.New(config.DefaultConfig(), config.Dependencies{Sources: append(sources, overrides), Resolver: resolver})
	if err != nil {
		return Config{}, err
	}
	snap, err := loader.Load(ctx)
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
	for _, component := range []struct {
		field string
		check func() error
	}{
		{"aws", c.AWS.Validate},
		{"table", c.Table.Validate},
		{"storage", c.Storage.Validate},
		{"queue", c.Queue.Validate},
		{"dead_letter_queue", c.DeadLetterQueue.Validate},
	} {
		if err := component.check(); err != nil {
			return fmt.Errorf("config: %s: %w", component.field, err)
		}
	}
	switch {
	case c.Worker.MessageTimeout <= 0 || c.Worker.Visibility <= c.Worker.MessageTimeout:
		return errors.New("config: worker.visibility must exceed a positive worker.message_timeout")
	case c.Extractor.Backend != "fake" && c.Extractor.Backend != "textract":
		return errors.New("config: extractor.backend must be fake or textract")
	case c.Classifier.Provider != "fake" && c.Classifier.Provider != "bedrock" && c.Classifier.Provider != "openai":
		return errors.New("config: classifier.provider must be fake, bedrock or openai")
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
