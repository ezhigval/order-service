package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/ezhigval/go-toolkit/httputil"
	"github.com/ezhigval/order-service/internal/model"
	"github.com/ezhigval/order-service/internal/repository"
	"github.com/ezhigval/order-service/internal/service"
	"github.com/go-chi/chi/v5"
)

type Handler struct {
	svc *service.OrderService
}

func New(svc *service.OrderService) *Handler {
	return &Handler{svc: svc}
}

func (h *Handler) CreateProduct(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SKU        string `json:"sku"`
		Name       string `json:"name"`
		Stock      int    `json:"stock"`
		PriceCents int64  `json:"price_cents"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.WriteError(w, httputil.NewAppError(http.StatusBadRequest, "BAD_REQUEST", "invalid json", err))
		return
	}
	p, err := h.svc.CreateProduct(r.Context(), req.SKU, req.Name, req.Stock, req.PriceCents)
	if err != nil {
		httputil.WriteError(w, httputil.NewAppError(http.StatusInternalServerError, "INTERNAL", "create product failed", err))
		return
	}
	httputil.WriteJSON(w, http.StatusCreated, p)
}

func (h *Handler) ListProducts(w http.ResponseWriter, r *http.Request) {
	products, err := h.svc.ListProducts(r.Context())
	if err != nil {
		httputil.WriteError(w, httputil.NewAppError(http.StatusInternalServerError, "INTERNAL", "list products failed", err))
		return
	}
	if products == nil {
		products = []model.Product{}
	}
	httputil.WriteJSON(w, http.StatusOK, products)
}

func (h *Handler) CreateOrder(w http.ResponseWriter, r *http.Request) {
	var req model.CreateOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.WriteError(w, httputil.NewAppError(http.StatusBadRequest, "BAD_REQUEST", "invalid json", err))
		return
	}

	key := r.Header.Get("Idempotency-Key")
	order, err := h.svc.CreateOrder(r.Context(), key, req)
	if err != nil {
		switch {
		case errors.Is(err, service.ErrEmptyOrder),
			errors.Is(err, service.ErrInvalidQuantity),
			errors.Is(err, service.ErrProductNotFound):
			httputil.WriteError(w, httputil.NewAppError(http.StatusBadRequest, "BAD_REQUEST", err.Error(), err))
		case errors.Is(err, repository.ErrInsufficientStock),
			errors.Is(err, repository.ErrOptimisticLock):
			httputil.WriteError(w, httputil.NewAppError(http.StatusConflict, "CONFLICT", err.Error(), err))
		default:
			httputil.WriteError(w, httputil.NewAppError(http.StatusInternalServerError, "INTERNAL", "create order failed", err))
		}
		return
	}
	httputil.WriteJSON(w, http.StatusCreated, order)
}

func (h *Handler) GetOrder(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(chi.URLParam(r, "id"), 10, 64)
	if err != nil {
		httputil.WriteError(w, httputil.NewAppError(http.StatusBadRequest, "BAD_REQUEST", "invalid order id", err))
		return
	}
	order, err := h.svc.GetOrder(r.Context(), id)
	if err != nil {
		httputil.WriteError(w, httputil.NewAppError(http.StatusInternalServerError, "INTERNAL", "get order failed", err))
		return
	}
	if order == nil {
		httputil.WriteError(w, httputil.NewAppError(http.StatusNotFound, "NOT_FOUND", "order not found", nil))
		return
	}
	httputil.WriteJSON(w, http.StatusOK, order)
}
