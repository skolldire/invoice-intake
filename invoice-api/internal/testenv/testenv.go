package testenv

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/skolldire/go-engine/aws/core"
)

func Session(t *testing.T) *core.Session {
	t.Helper()
	endpoint := os.Getenv("GO_ENGINE_AWS_EMULATOR_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires the AWS Emulator: docker compose up, then export the variables in README \"Run the tests\"")
	}
	s, err := core.Load(context.Background(), core.Config{Region: "us-east-1", Endpoint: endpoint, Timeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func Name(t *testing.T, prefix string) string {
	r := strings.NewReplacer("/", "-", "_", "-")
	return strings.ToLower(fmt.Sprintf("%s-%s-%d", prefix, r.Replace(t.Name()), time.Now().UnixNano()%1e9))
}
