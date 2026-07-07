package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/ezhigval/order-service/internal/kafka"
	"github.com/ezhigval/order-service/internal/repository"
)

type Relay struct {
	outbox    *repository.OutboxRepository
	publisher *kafka.Publisher
	interval  time.Duration
	log       *slog.Logger
}

func NewRelay(
	outbox *repository.OutboxRepository,
	publisher *kafka.Publisher,
	interval time.Duration,
	log *slog.Logger,
) *Relay {
	return &Relay{
		outbox:    outbox,
		publisher: publisher,
		interval:  interval,
		log:       log,
	}
}

func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.poll(ctx); err != nil {
				r.log.Error("outbox relay failed", "error", err)
			}
		}
	}
}

func (r *Relay) poll(ctx context.Context) error {
	events, err := r.outbox.FetchUnpublished(ctx, 50)
	if err != nil {
		return err
	}
	for _, e := range events {
		key := []byte(strconv.FormatInt(e.AggregateID, 10))
		envelope, err := wrapEvent(e.EventType, e.Payload)
		if err != nil {
			return err
		}
		if err := r.publisher.Publish(ctx, key, envelope); err != nil {
			return fmt.Errorf("publish event %d: %w", e.ID, err)
		}
		if err := r.outbox.MarkPublished(ctx, e.ID); err != nil {
			return err
		}
		r.log.Info("outbox published", "event_id", e.ID, "type", e.EventType)
	}
	return nil
}

func wrapEvent(eventType string, payload []byte) ([]byte, error) {
	return json.Marshal(map[string]json.RawMessage{
		"event_type": json.RawMessage(mustQuote(eventType)),
		"payload":    json.RawMessage(payload),
	})
}

func mustQuote(s string) []byte {
	b, _ := json.Marshal(s)
	return b
}
