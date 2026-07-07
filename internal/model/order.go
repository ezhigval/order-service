package model

import "time"

type OrderStatus string

const (
	OrderPending   OrderStatus = "pending"
	OrderPaid      OrderStatus = "paid"
	OrderShipped   OrderStatus = "shipped"
	OrderCancelled OrderStatus = "cancelled"
)

type Product struct {
	ID      int64  `json:"id"`
	SKU     string `json:"sku"`
	Name    string `json:"name"`
	Stock   int    `json:"stock"`
	Version int    `json:"version"`
	Price   int64  `json:"price_cents"`
}

type OrderItem struct {
	ProductID int64 `json:"product_id"`
	Qty       int   `json:"qty"`
	Price     int64 `json:"price_cents"`
}

type Order struct {
	ID             int64       `json:"id"`
	Status         OrderStatus `json:"status"`
	IdempotencyKey string      `json:"idempotency_key,omitempty"`
	TotalCents     int64       `json:"total_cents"`
	Items          []OrderItem `json:"items"`
	CreatedAt      time.Time   `json:"created_at"`
	UpdatedAt      time.Time   `json:"updated_at"`
}

type CreateOrderRequest struct {
	Items []OrderItem `json:"items"`
}

type OutboxEvent struct {
	ID          int64
	AggregateID int64
	EventType   string
	Payload     []byte
}

const (
	EventOrderCreated      = "order.created"
	EventPaymentCompleted  = "payment.completed"
	EventOrderShipped      = "order.shipped"
	EventOrderCancelled    = "order.cancelled"
)
