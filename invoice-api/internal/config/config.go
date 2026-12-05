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

	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/aws/storage"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/go-engine/config"
	"github.com/skolldire/go-engine/config/env"
	yamlsource "github.com/skolldire/go-engine/config/yaml"
	"github.com/skolldire/go-engine/logging"
	"github.com/skolldire/go-engine/router"
	httpadapter "github.com/skolldire/invoice-intake/invoice-api/internal/adapter/http"
)

type Config struct {
	Environment string `mapstructure:"-"`

	Provision       bool                `mapstructure:"provision"`
	AWS             core.Config         `mapstructure:"aws"`
	Table           table.Config        `mapstructure:"table"`
	Storage         storage.Config      `mapstructure:"storage"`
	Queue           queue.Config        `mapstructure:"queue"`
	DeadLetterQueue queue.Config        `mapstructure:"dead_letter_queue"`
	Upload          Upload              `mapstructure:"upload"`
	Worker          Worker              `mapstructure:"worker"`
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

type Worker struct {
	Visibility time.Duration `mapstructure:"visibility"`
}

type Listing struct {
	MaxIndexPages int `mapstructure:"max_index_pages"`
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
	case c.Upload.MaxBytes <= 0 || (c.Storage.MaxObjectBytes > 0 && c.Upload.MaxBytes > c.Storage.MaxObjectBytes) || c.Upload.URLTTL <= 0:
		return errors.New("config: upload requires a positive max_bytes within the storage limit and a positive url_ttl")
	case c.Worker.Visibility <= 0:
		return errors.New("config: worker.visibility must be positive")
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
