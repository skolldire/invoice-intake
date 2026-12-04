package app

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/skolldire/invoice-intake/internal/adapter/dynamo"
)

// maxReceiveCount exceeds process.max_attempts, so the worker, not the redrive
// policy, decides when a running extraction is abandoned.
const maxReceiveCount = 25

// provision idempotently creates the versioned bucket, the queue with its
// dead-letter queue and the table. It runs only when provision is true (local);
// other environments get these from deploy/template.yaml. go-engine adapters
// have no administrative operations, so this uses the SDK clients directly.
func (a *App) provision(ctx context.Context) error {
	raw := a.session.Raw()
	b := s3.NewFromConfig(raw, func(o *s3.Options) { o.UsePathStyle = true })
	if _, err := b.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(a.Cfg.Storage.Bucket)}); err != nil && !strings.Contains(err.Error(), "BucketAlready") {
		return fmt.Errorf("create bucket: %w", err)
	}
	if _, err := b.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(a.Cfg.Storage.Bucket),
		VersioningConfiguration: &s3types.VersioningConfiguration{Status: s3types.BucketVersioningStatusEnabled}}); err != nil {
		return fmt.Errorf("enable versioning: %w", err)
	}
	q := sqs.NewFromConfig(raw)
	dlq, err := q.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(a.Cfg.DeadLetterQueue.Name)})
	if err != nil {
		return fmt.Errorf("create dead-letter queue: %w", err)
	}
	attrs, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: dlq.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
	if err != nil {
		return err
	}
	redrive, _ := json.Marshal(map[string]any{"deadLetterTargetArn": attrs.Attributes["QueueArn"], "maxReceiveCount": maxReceiveCount})
	if _, err := q.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(a.Cfg.Queue.Name), Attributes: map[string]string{
		"RedrivePolicy": string(redrive), "VisibilityTimeout": fmt.Sprint(int(a.Cfg.Worker.Visibility.Seconds()))}}); err != nil {
		return fmt.Errorf("create queue: %w", err)
	}
	if err := dynamo.CreateTable(ctx, dynamodb.NewFromConfig(raw), a.Cfg.Table.Name); err != nil {
		return err
	}
	a.Log.InfoContext(ctx, "local resources ready", "bucket", a.Cfg.Storage.Bucket, "queue", a.Cfg.Queue.Name, "table", a.Cfg.Table.Name)
	return nil
}
