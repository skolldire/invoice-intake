package sqs

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"

	"github.com/skolldire/go-engine/aws/lambdaevents"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/internal/adapter/event"
	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/application/usecase"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

type Processor interface {
	Execute(ctx context.Context, in usecase.ProcessInput) error
}

type Handler struct{ uc Processor }

func NewHandler(uc Processor) Handler { return Handler{uc} }

func (h Handler) Handle(ctx context.Context, m queue.Message[event.InvoiceQueued]) error {
	if err := m.Body.Validate(); err != nil {
		return queue.Permanent(err)
	}
	payload, err := json.Marshal(m.Body)
	if err != nil {
		return queue.Permanent(err)
	}
	return Classify(h.uc.Execute(ctx, usecase.ProcessInput{
		EventID: m.Body.EventID, TenantID: invoice.TenantID(m.Body.TenantID), InvoiceID: invoice.ID(m.Body.InvoiceID),
		VersionID: m.Body.VersionID, Payload: payload, Attempt: m.ReceiveCount,
	}))
}

func Classify(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, port.ErrNotFound), errors.Is(err, port.ErrEventConflict),
		errors.Is(err, invoice.ErrInvalid), errors.Is(err, invoice.ErrTransition):
		return queue.Permanent(err)
	}
	return err
}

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

func DeadLetter(dlq queue.Queue, log *slog.Logger) func(context.Context, queue.DeadLetterDelivery) error {
	return func(ctx context.Context, d queue.DeadLetterDelivery) error {
		return forward(ctx, dlq, log, d.ID, d.Body, d.Attributes, d.Reason)
	}
}

func LambdaDeadLetter(dlq queue.Queue, log *slog.Logger) func(context.Context, lambdaevents.Delivery) error {
	return func(ctx context.Context, d lambdaevents.Delivery) error {
		return forward(ctx, dlq, log, d.ID, d.Body, d.Headers, d.Reason)
	}
}

func forward(ctx context.Context, dlq queue.Queue, log *slog.Logger, id string, body []byte, attrs map[string]string, reason string) error {
	a := maps.Clone(attrs)
	if a == nil {
		a = map[string]string{}
	}
	a["dead_letter_reason"] = reason
	log.WarnContext(ctx, "delivery dead-lettered", "message_id", id, "reason", reason)
	_, err := dlq.Send(ctx, body, a)
	return err
}
