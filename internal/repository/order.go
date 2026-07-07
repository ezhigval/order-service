package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ezhigval/order-service/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type OrderRepository struct {
	pool *pgxpool.Pool
}

func NewOrderRepository(pool *pgxpool.Pool) *OrderRepository {
	return &OrderRepository{pool: pool}
}

func (r *OrderRepository) Begin(ctx context.Context) (pgx.Tx, error) {
	return r.pool.Begin(ctx)
}

func (r *OrderRepository) GetByID(ctx context.Context, id int64) (*model.Order, error) {
	var o model.Order
	err := r.pool.QueryRow(ctx, `
		SELECT id, status, COALESCE(idempotency_key, ''), total_cents, created_at, updated_at
		FROM orders WHERE id = $1
	`, id).Scan(&o.ID, &o.Status, &o.IdempotencyKey, &o.TotalCents, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get order: %w", err)
	}

	items, err := r.loadItems(ctx, r.pool, id)
	if err != nil {
		return nil, err
	}
	o.Items = items
	return &o, nil
}

func (r *OrderRepository) GetByIdempotencyKey(ctx context.Context, key string) (*model.Order, error) {
	var o model.Order
	err := r.pool.QueryRow(ctx, `
		SELECT id, status, COALESCE(idempotency_key, ''), total_cents, created_at, updated_at
		FROM orders WHERE idempotency_key = $1
	`, key).Scan(&o.ID, &o.Status, &o.IdempotencyKey, &o.TotalCents, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get by idempotency: %w", err)
	}
	items, err := r.loadItems(ctx, r.pool, o.ID)
	if err != nil {
		return nil, err
	}
	o.Items = items
	return &o, nil
}

func (r *OrderRepository) CreateWithOutbox(
	ctx context.Context,
	tx pgx.Tx,
	key string,
	items []model.OrderItem,
	total int64,
) (*model.Order, error) {
	var o model.Order
	err := tx.QueryRow(ctx, `
		INSERT INTO orders (status, idempotency_key, total_cents)
		VALUES ($1, $2, $3)
		RETURNING id, status, COALESCE(idempotency_key, ''), total_cents, created_at, updated_at
	`, model.OrderPending, nullIfEmpty(key), total).Scan(
		&o.ID, &o.Status, &o.IdempotencyKey, &o.TotalCents, &o.CreatedAt, &o.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("insert order: %w", err)
	}

	for _, item := range items {
		_, err := tx.Exec(ctx, `
			INSERT INTO order_items (order_id, product_id, qty, price_cents)
			VALUES ($1, $2, $3, $4)
		`, o.ID, item.ProductID, item.Qty, item.Price)
		if err != nil {
			return nil, fmt.Errorf("insert order item: %w", err)
		}
	}
	o.Items = items

	payload, err := json.Marshal(map[string]any{
		"order_id":    o.ID,
		"total_cents": o.TotalCents,
		"items":       items,
		"occurred_at": time.Now().UTC(),
	})
	if err != nil {
		return nil, err
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (aggregate_id, event_type, payload)
		VALUES ($1, $2, $3)
	`, o.ID, model.EventOrderCreated, payload)
	if err != nil {
		return nil, fmt.Errorf("insert outbox: %w", err)
	}

	return &o, nil
}

func (r *OrderRepository) UpdateStatus(ctx context.Context, id int64, status model.OrderStatus) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE orders SET status = $1, updated_at = NOW() WHERE id = $2
	`, status, id)
	if err != nil {
		return fmt.Errorf("update status: %w", err)
	}
	return nil
}

func (r *OrderRepository) InsertOutboxEvent(ctx context.Context, tx pgx.Tx, aggregateID int64, eventType string, payload []byte) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO outbox (aggregate_id, event_type, payload)
		VALUES ($1, $2, $3)
	`, aggregateID, eventType, payload)
	return err
}

func (r *OrderRepository) loadItems(ctx context.Context, q interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}, orderID int64) ([]model.OrderItem, error) {
	rows, err := q.Query(ctx, `
		SELECT product_id, qty, price_cents FROM order_items WHERE order_id = $1
	`, orderID)
	if err != nil {
		return nil, fmt.Errorf("load items: %w", err)
	}
	defer rows.Close()

	var items []model.OrderItem
	for rows.Next() {
		var item model.OrderItem
		if err := rows.Scan(&item.ProductID, &item.Qty, &item.Price); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func nullIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
