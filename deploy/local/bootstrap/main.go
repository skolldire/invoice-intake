// Command bootstrap creates the local AWS Emulator resources named in the
// configuration: a versioned bucket, the queue with its dead-letter queue and
// the DynamoDB table with the GSI1 listing index. It is idempotent.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/invoice-intake/internal/adapter/dynamo"
	"github.com/skolldire/invoice-intake/internal/config"
)

// maxReceiveCount must exceed process.max_attempts so the worker, not the
// redrive policy, decides when a running extraction is abandoned.
const maxReceiveCount = 25

func main() {
	if err := run(context.Background()); err != nil {
		slog.Error("bootstrap failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	cfg, err := config.Load(ctx, config.Path())
	if err != nil {
		return err
	}
	session, err := core.Load(ctx, cfg.AWS)
	if err != nil {
		return err
	}
	raw := session.Raw()
	s3c := s3.NewFromConfig(raw, func(o *s3.Options) { o.UsePathStyle = true })
	if _, err := s3c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(cfg.Storage.Bucket)}); err != nil && !exists(err) {
		return fmt.Errorf("create bucket: %w", err)
	}
	if _, err := s3c.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(cfg.Storage.Bucket),
		VersioningConfiguration: &s3types.VersioningConfiguration{Status: s3types.BucketVersioningStatusEnabled}}); err != nil {
		return fmt.Errorf("enable versioning: %w", err)
	}
	q := sqs.NewFromConfig(raw)
	dlq, err := q.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(cfg.DeadLetterQueue.Name)})
	if err != nil {
		return fmt.Errorf("create dead-letter queue: %w", err)
	}
	attrs, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: dlq.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
	if err != nil {
		return err
	}
	redrive, _ := json.Marshal(map[string]any{"deadLetterTargetArn": attrs.Attributes["QueueArn"], "maxReceiveCount": maxReceiveCount})
	if _, err := q.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(cfg.Queue.Name), Attributes: map[string]string{
		"RedrivePolicy": string(redrive), "VisibilityTimeout": fmt.Sprint(int(cfg.Worker.Visibility.Seconds()))}}); err != nil {
		return fmt.Errorf("create queue: %w", err)
	}
	if err := dynamo.CreateTable(ctx, dynamodb.NewFromConfig(raw), cfg.Table.Name); err != nil {
		return err
	}
	slog.Info("emulator resources ready", "bucket", cfg.Storage.Bucket, "queue", cfg.Queue.Name, "table", cfg.Table.Name)
	return nil
}

func exists(err error) bool {
	return strings.Contains(err.Error(), "BucketAlreadyOwnedByYou") || strings.Contains(err.Error(), "BucketAlreadyExists")
}
