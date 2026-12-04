package config

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

func load(t *testing.T, vars map[string]string) (Config, error) {
	t.Helper()
	vars["INVOICE_INTAKE_CONFIG_DIR"] = "../../deploy/config"
	return Load(context.Background(), func(k string) (string, bool) { v, ok := vars[k]; return v, ok })
}

func TestLocalMergesBaseAndEnvironment(t *testing.T) {
	c, err := load(t, map[string]string{"INVOICE_INTAKE_ENV": "local"})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(c.Roles, []string{"api", "relay", "worker"}) {
		t.Fatalf("roles %v", c.Roles)
	}
	if c.Environment != "local" || c.Persistence != Memory || !c.Provision || c.AWS.Endpoint == "" || len(c.Roles) != 3 ||
		c.Extractor.Backend != "fake" || c.Upload.URLTTL != 15*time.Minute || c.Listing.MaxIndexPages != 3 {
		t.Fatalf("unexpected %+v", c)
	}
}

func TestEnvironmentVariablesOverrideFiles(t *testing.T) {
	c, err := load(t, map[string]string{
		"INVOICE_INTAKE_ENV":                 "local",
		"INVOICE_INTAKE_QUEUE_NAME":          "custom-queue",
		"INVOICE_INTAKE_WORKER_POLL":         "2s",
		"INVOICE_INTAKE_CLASSIFIER_PROVIDER": "openai",
	})
	if err != nil {
		t.Fatal(err)
	}
	if c.Queue.Name != "custom-queue" || c.Worker.Poll != 2*time.Second || c.Classifier.Provider != "openai" {
		t.Fatalf("overrides not applied: %+v", c)
	}
}

func TestProductionRoles(t *testing.T) {
	for roles, ok := range map[string]bool{"api": true, "relay": true, "worker-lambda": true, "api,worker-lambda": false, "queue": false} {
		_, err := load(t, map[string]string{"INVOICE_INTAKE_ENV": "prod", "INVOICE_INTAKE_ROLES": roles})
		if (err == nil) != ok {
			t.Errorf("roles %q: %v", roles, err)
		}
	}
	_, err := load(t, map[string]string{"INVOICE_INTAKE_ENV": "prod", "INVOICE_INTAKE_PERSISTENCE": "memory"})
	if err == nil || !strings.Contains(err.Error(), "memory persistence") {
		t.Fatalf("memory with a single role must fail: %v", err)
	}
}

func TestEnvironmentIsRequired(t *testing.T) {
	for _, name := range []string{"", "../etc", "Prod"} {
		if _, err := load(t, map[string]string{"INVOICE_INTAKE_ENV": name}); err == nil {
			t.Errorf("environment %q accepted", name)
		}
	}
	if _, err := load(t, map[string]string{"INVOICE_INTAKE_ENV": "staging"}); err == nil {
		t.Error("missing staging.yaml accepted")
	}
}

func TestBindingsUsePrefix(t *testing.T) {
	b := Bindings()
	if b["aws.endpoint"] != "INVOICE_INTAKE_AWS_ENDPOINT" || b["classifier.openai.model"] != "INVOICE_INTAKE_CLASSIFIER_OPENAI_MODEL" || b["queue.name"] != "INVOICE_INTAKE_QUEUE_NAME" {
		t.Fatalf("bindings: %d entries", len(b))
	}
	if _, ok := b["roles"]; ok {
		t.Fatal("lists cannot be merged from env text; they use YAML references")
	}
	if _, ok := b["environment"]; ok {
		t.Fatal("Environment comes from INVOICE_INTAKE_ENV only")
	}
}
