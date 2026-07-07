package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/ezhigval/order-service/internal/idempotency"
	"github.com/ezhigval/order-service/internal/model"
	"github.com/ezhigval/order-service/internal/repository"
)

var (
	ErrEmptyOrder       = errors.New("order must contain at least one item")
	ErrProductNotFound  = errors.New("product not found")
	ErrInvalidQuantity  = errors.New("quantity must be positive")
)

type OrderService struct {
	products    *repository.ProductRepository
	orders      *repository.OrderRepository
	idempotency *idempotency.Store
}

func NewOrderService(
	products *repository.ProductRepository,
	orders *repository.OrderRepository,
	idempotency *idempotency.Store,
) *OrderService {
	return &OrderService{
		products:    products,
		orders:      orders,
		idempotency: idempotency,
	}
}

func (s *OrderService) CreateOrder(ctx context.Context, key string, req model.CreateOrderRequest) (*model.Order, error) {
	if len(req.Items) == 0 {
		return nil, ErrEmptyOrder
	}

	if key != "" {
		if cachedID, ok, err := s.idempotency.GetOrderID(ctx, key); err != nil {
			return nil, err
		} else if ok {
			return s.orders.GetByID(ctx, cachedID)
		}
		existing, err := s.orders.GetByIdempotencyKey(ctx, key)
		if err != nil {
			return nil, err
		}
		if existing != nil {
			_ = s.idempotency.Save(ctx, key, existing.ID)
			return existing, nil
		}
	}

	resolved := make([]model.OrderItem, 0, len(req.Items))
	var total int64

	for _, item := range req.Items {
		if item.Qty <= 0 {
			return nil, ErrInvalidQuantity
		}
		product, err := s.products.GetByID(ctx, item.ProductID)
		if err != nil {
			return nil, err
		}
		if product == nil {
			return nil, fmt.Errorf("%w: id=%d", ErrProductNotFound, item.ProductID)
		}
		if product.Stock < item.Qty {
			return nil, repository.ErrInsufficientStock
		}
		lineTotal := product.Price * int64(item.Qty)
		total += lineTotal
		resolved = append(resolved, model.OrderItem{
			ProductID: product.ID,
			Qty:       item.Qty,
			Price:     product.Price,
		})
	}

	tx, err := s.orders.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	for i, item := range resolved {
		product, err := s.products.GetByID(ctx, item.ProductID)
		if err != nil {
			return nil, err
		}
		if err := s.products.ReserveStock(ctx, tx, item.ProductID, item.Qty, product.Version); err != nil {
			return nil, err
		}
		resolved[i].Price = product.Price
	}

	order, err := s.orders.CreateWithOutbox(ctx, tx, key, resolved, total)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}

	if key != "" {
		_ = s.idempotency.Save(ctx, key, order.ID)
	}

	return order, nil
}

func (s *OrderService) GetOrder(ctx context.Context, id int64) (*model.Order, error) {
	return s.orders.GetByID(ctx, id)
}

func (s *OrderService) ListProducts(ctx context.Context) ([]model.Product, error) {
	return s.products.List(ctx)
}

func (s *OrderService) CreateProduct(ctx context.Context, sku, name string, stock int, price int64) (*model.Product, error) {
	return s.products.Create(ctx, sku, name, stock, price)
}

func (s *OrderService) MarkPaid(ctx context.Context, orderID int64) error {
	return s.orders.UpdateStatus(ctx, orderID, model.OrderPaid)
}

func (s *OrderService) MarkShipped(ctx context.Context, orderID int64) error {
	return s.orders.UpdateStatus(ctx, orderID, model.OrderShipped)
}
