package config

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"strings"

	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/go-engine/config"
	"github.com/skolldire/go-engine/config/env"
	yamlsource "github.com/skolldire/go-engine/config/yaml"
	"github.com/skolldire/go-engine/logging"
	"github.com/skolldire/invoice-intake/relay-lambda/internal/adapter/relay"
)

type Config struct {
	Environment string `mapstructure:"-"`

	AWS     core.Config    `mapstructure:"aws"`
	Table   table.Config   `mapstructure:"table"`
	Queue   queue.Config   `mapstructure:"queue"`
	Relay   relay.Config   `mapstructure:"relay"`
	Logging logging.Config `mapstructure:"logging"`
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

		{"queue", c.Queue.Validate},
	} {
		if err := component.check(); err != nil {
			return fmt.Errorf("config: %s: %w", component.field, err)
		}
	}
	switch {
	case c.Relay.PollInterval <= 0 || c.Relay.ReconcileInterval <= 0 || c.Relay.PageSize <= 0 || c.Relay.ReservationTTL <= 0:
		return errors.New("config: relay requires positive intervals, page_size and reservation_ttl")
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
