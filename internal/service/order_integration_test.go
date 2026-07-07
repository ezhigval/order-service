package service_test

import (
	"context"
	"testing"

	"github.com/ezhigval/order-service/internal/model"
	"github.com/ezhigval/order-service/internal/repository"
	"github.com/ezhigval/order-service/internal/service"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestCreateOrder_reservesInventory(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}

	ctx := context.Background()
	pg, err := postgres.Run(ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("orders"),
		postgres.WithUsername("orders"),
		postgres.WithPassword("orders"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
		),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pg.Terminate(ctx) })

	connStr, err := pg.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)

	pool, err := pgxpool.New(ctx, connStr)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	applyMigrations(t, ctx, pool)

	products := repository.NewProductRepository(pool)
	orders := repository.NewOrderRepository(pool)
	svc := service.NewOrderService(products, orders, nil)

	p, err := svc.CreateProduct(ctx, "SKU-1", "Widget", 10, 500)
	require.NoError(t, err)

	order, err := svc.CreateOrder(ctx, "", model.CreateOrderRequest{
		Items: []model.OrderItem{{ProductID: p.ID, Qty: 3}},
	})
	require.NoError(t, err)
	require.Equal(t, model.OrderPending, order.Status)
	require.Equal(t, int64(1500), order.TotalCents)

	updated, err := products.GetByID(ctx, p.ID)
	require.NoError(t, err)
	require.Equal(t, 7, updated.Stock)
	require.Equal(t, 1, updated.Version)
}

func applyMigrations(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS products (
			id BIGSERIAL PRIMARY KEY, sku TEXT NOT NULL UNIQUE, name TEXT NOT NULL,
			stock INT NOT NULL DEFAULT 0, version INT NOT NULL DEFAULT 0,
			price_cents BIGINT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
		CREATE TABLE IF NOT EXISTS orders (
			id BIGSERIAL PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending',
			idempotency_key TEXT UNIQUE, total_cents BIGINT NOT NULL DEFAULT 0,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
		CREATE TABLE IF NOT EXISTS order_items (
			id BIGSERIAL PRIMARY KEY, order_id BIGINT NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
			product_id BIGINT NOT NULL REFERENCES products(id), qty INT NOT NULL, price_cents BIGINT NOT NULL
		);
		CREATE TABLE IF NOT EXISTS outbox (
			id BIGSERIAL PRIMARY KEY, aggregate_id BIGINT NOT NULL, event_type TEXT NOT NULL,
			payload JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), published_at TIMESTAMPTZ
		);
	`)
	require.NoError(t, err)
}
