package app

import (
	"context"
	"errors"
	"strconv"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/skolldire/go-engine/aws/queue"
)

// ConsumeLocal supplies Lambda's SQS event source mapping for the local profile.
func (a *App) ConsumeLocal(ctx context.Context, invoke sqsInvocation) error {
	client := a.queue.Raw()
	location, err := client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(a.Cfg.Queue.Name)})
	if err != nil {
		return err
	}
	info, err := client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl: location.QueueUrl, AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameQueueArn},
	})
	if err != nil {
		return err
	}
	arn := info.Attributes[string(types.QueueAttributeNameQueueArn)]
	if arn == "" {
		return errors.New("local SQS mapping: missing queue ARN")
	}
	w := a.Cfg.Worker
	opts := queue.DefaultConsumeOptions()
	opts.Workers, opts.Poll, opts.Visibility = w.Workers, w.Poll, w.Visibility
	opts.MessageTimeout, opts.RetryBase, opts.RetryMax = w.MessageTimeout+w.LambdaMargin, w.RetryBase, w.RetryMax
	a.Log.InfoContext(ctx, "local Lambda event source mapping", "queue", a.Cfg.Queue.Name)
	return a.queue.Consume(ctx, func(ctx context.Context, m queue.Message[[]byte]) error {
		attributes := make(map[string]events.SQSMessageAttribute, len(m.Attributes))
		for key, value := range m.Attributes {
			attributes[key] = events.SQSMessageAttribute{StringValue: aws.String(value), DataType: "String"}
		}
		record := events.SQSMessage{
			MessageId: m.ID, Body: string(m.Body), EventSource: "aws:sqs", EventSourceARN: arn, AWSRegion: a.Cfg.AWS.Region,
			Attributes: map[string]string{"ApproximateReceiveCount": strconv.Itoa(m.ReceiveCount)}, MessageAttributes: attributes,
		}
		response, err := invoke(ctx, events.SQSEvent{Records: []events.SQSMessage{record}})
		if err == nil && len(response.BatchItemFailures) != 0 {
			return errors.New("local Lambda invocation requested SQS retry")
		}
		return err
	}, opts)
}
