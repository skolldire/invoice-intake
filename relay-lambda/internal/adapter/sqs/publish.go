package sqs

import (
	"context"
	"maps"

	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/outbox"
)

func Publisher(q queue.Queue) outbox.Publisher {
	return outbox.PublisherFunc(func(ctx context.Context, e outbox.Event) error {
		attrs := maps.Clone(e.Headers)
		if attrs == nil {
			attrs = map[string]string{}
		}
		attrs["event_id"], attrs["event_type"] = e.ID, e.Topic
		_, err := q.Send(ctx, e.Body, attrs)
		return err
	})
}
