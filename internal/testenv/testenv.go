package testenv

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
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

func Queue(t *testing.T, s *core.Session, name string) string {
	t.Helper()
	c := sqs.NewFromConfig(s.Raw())
	out, err := c.CreateQueue(t.Context(), &sqs.CreateQueueInput{QueueName: aws.String(name)})
	if err != nil {
		t.Fatal(err)
	}
	attrs, err := c.GetQueueAttributes(t.Context(), &sqs.GetQueueAttributesInput{QueueUrl: out.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
	if err != nil {
		t.Fatal(err)
	}
	return attrs.Attributes["QueueArn"]
}
