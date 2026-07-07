package saga

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"time"

	"github.com/ezhigval/order-service/internal/kafka"
	"github.com/ezhigval/order-service/internal/model"
	"github.com/ezhigval/order-service/internal/service"
	kafkago "github.com/segmentio/kafka-go"
)

type Worker struct {
	consumer  *kafka.Consumer
	publisher *kafka.Publisher
	svc       *service.OrderService
	log       *slog.Logger
}

func NewWorker(
	consumer *kafka.Consumer,
	publisher *kafka.Publisher,
	svc *service.OrderService,
	log *slog.Logger,
) *Worker {
	return &Worker{
		consumer:  consumer,
		publisher: publisher,
		svc:       svc,
		log:       log,
	}
}

func (w *Worker) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
			msg, err := w.consumer.ReadMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				w.log.Error("kafka read failed", "error", err)
				time.Sleep(time.Second)
				continue
			}
			if err := w.handle(ctx, msg); err != nil {
				w.log.Error("saga handle failed", "error", err, "key", string(msg.Key))
			}
		}
	}
}

func (w *Worker) handle(ctx context.Context, msg kafkago.Message) error {
	eventType, payload, err := parseEnvelope(msg.Value)
	if err != nil {
		return err
	}

	switch eventType {
	case model.EventOrderCreated:
		return w.onOrderCreated(ctx, payload)
	case model.EventPaymentCompleted:
		return w.onPaymentCompleted(ctx, payload)
	case model.EventOrderShipped:
		return w.onOrderShipped(ctx, payload)
	default:
		return nil
	}
}

func parseEnvelope(raw []byte) (string, json.RawMessage, error) {
	var envelope struct {
		EventType string          `json:"event_type"`
		Payload   json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return "", nil, err
	}
	if envelope.EventType == "" {
		return "", nil, nil
	}
	return envelope.EventType, envelope.Payload, nil
}

func (w *Worker) onOrderCreated(ctx context.Context, raw json.RawMessage) error {
	var payload struct {
		OrderID int64 `json:"order_id"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return err
	}

	w.log.Info("mock payment processing", "order_id", payload.OrderID)
	time.Sleep(200 * time.Millisecond)

	paymentPayload, _ := json.Marshal(map[string]any{
		"order_id":    payload.OrderID,
		"payment_id":  payload.OrderID,
		"status":      "completed",
		"occurred_at": time.Now().UTC(),
	})

	return w.publish(ctx, payload.OrderID, model.EventPaymentCompleted, paymentPayload)
}

func (w *Worker) onPaymentCompleted(ctx context.Context, raw json.RawMessage) error {
	var payload struct {
		OrderID int64 `json:"order_id"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return err
	}

	if err := w.svc.MarkPaid(ctx, payload.OrderID); err != nil {
		return err
	}

	shippedPayload, _ := json.Marshal(map[string]any{
		"order_id":   payload.OrderID,
		"shipped_at": time.Now().UTC(),
	})
	w.log.Info("order paid, scheduling ship", "order_id", payload.OrderID)

	return w.publish(ctx, payload.OrderID, model.EventOrderShipped, shippedPayload)
}

func (w *Worker) onOrderShipped(ctx context.Context, raw json.RawMessage) error {
	var payload struct {
		OrderID int64 `json:"order_id"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return err
	}
	w.log.Info("order shipped", "order_id", payload.OrderID)
	return w.svc.MarkShipped(ctx, payload.OrderID)
}

func (w *Worker) publish(ctx context.Context, orderID int64, eventType string, payload []byte) error {
	envelope, err := json.Marshal(map[string]json.RawMessage{
		"event_type": json.RawMessage(mustQuote(eventType)),
		"payload":    json.RawMessage(payload),
	})
	if err != nil {
		return err
	}
	key := []byte(strconv.FormatInt(orderID, 10))
	return w.publisher.Publish(ctx, key, envelope)
}

func mustQuote(s string) []byte {
	b, _ := json.Marshal(s)
	return b
}
