package config

import (
	"context"
	"testing"
	"time"
)

func TestLoadLocalConfig(t *testing.T) {
	c, err := Load(context.Background(), "../../deploy/local/config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if c.Persistence != Memory || c.Upload.URLTTL != 15*time.Minute || c.Listing.MaxIndexPages != 3 || c.Classifier.OpenAI.Model == "" || c.Server.Listen == "" {
		t.Fatalf("unexpected %+v", c)
	}
}
