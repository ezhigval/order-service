package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/ezhigval/order-service/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrOptimisticLock = errors.New("inventory conflict: optimistic lock failed")
var ErrInsufficientStock = errors.New("insufficient stock")

type ProductRepository struct {
	pool *pgxpool.Pool
}

func NewProductRepository(pool *pgxpool.Pool) *ProductRepository {
	return &ProductRepository{pool: pool}
}

func (r *ProductRepository) Create(ctx context.Context, sku, name string, stock int, price int64) (*model.Product, error) {
	var p model.Product
	err := r.pool.QueryRow(ctx, `
		INSERT INTO products (sku, name, stock, price_cents)
		VALUES ($1, $2, $3, $4)
		RETURNING id, sku, name, stock, version, price_cents
	`, sku, name, stock, price).Scan(&p.ID, &p.SKU, &p.Name, &p.Stock, &p.Version, &p.Price)
	if err != nil {
		return nil, fmt.Errorf("create product: %w", err)
	}
	return &p, nil
}

func (r *ProductRepository) GetByID(ctx context.Context, id int64) (*model.Product, error) {
	var p model.Product
	err := r.pool.QueryRow(ctx, `
		SELECT id, sku, name, stock, version, price_cents FROM products WHERE id = $1
	`, id).Scan(&p.ID, &p.SKU, &p.Name, &p.Stock, &p.Version, &p.Price)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get product: %w", err)
	}
	return &p, nil
}

func (r *ProductRepository) List(ctx context.Context) ([]model.Product, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, sku, name, stock, version, price_cents FROM products ORDER BY id
	`)
	if err != nil {
		return nil, fmt.Errorf("list products: %w", err)
	}
	defer rows.Close()

	var products []model.Product
	for rows.Next() {
		var p model.Product
		if err := rows.Scan(&p.ID, &p.SKU, &p.Name, &p.Stock, &p.Version, &p.Price); err != nil {
			return nil, err
		}
		products = append(products, p)
	}
	return products, rows.Err()
}

// ReserveStock decrements stock with optimistic locking inside an existing transaction.
func (r *ProductRepository) ReserveStock(ctx context.Context, tx pgx.Tx, productID int64, qty int, version int) error {
	tag, err := tx.Exec(ctx, `
		UPDATE products
		SET stock = stock - $1, version = version + 1
		WHERE id = $2 AND version = $3 AND stock >= $1
	`, qty, productID, version)
	if err != nil {
		return fmt.Errorf("reserve stock: %w", err)
	}
	if tag.RowsAffected() == 0 {
		var stock int
		err := tx.QueryRow(ctx, `SELECT stock FROM products WHERE id = $1`, productID).Scan(&stock)
		if err != nil {
			return ErrOptimisticLock
		}
		if stock < qty {
			return ErrInsufficientStock
		}
		return ErrOptimisticLock
	}
	return nil
}
