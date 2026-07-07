# order-service

![Go](https://img.shields.io/badge/Go-1.25-00ADD8?logo=go&logoColor=white)
[![CI](https://github.com/ezhigval/order-service/actions/workflows/ci.yml/badge.svg)](https://github.com/ezhigval/order-service/actions/workflows/ci.yml)
![License](https://img.shields.io/badge/license-MIT-blue)
![Tier](https://img.shields.io/badge/tier-middle-5319e7)

**English** · [Русский](README.ru.md)

E-commerce order core with **transactional outbox**, Kafka events, and a mock payment→ship saga.

Inventory, idempotency keys, and async workflows — closer to a real service than plain CRUD.

## Quick start

```bash
make docker-up
# seed a product
curl -s -X POST localhost:8085/api/v1/products \
  -H 'Content-Type: application/json' \
  -d '{"sku":"W-01","name":"Widget","stock":100,"price_cents":990}' | jq

# create order (Idempotency-Key optional but recommended)
curl -s -X POST localhost:8085/api/v1/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-001' \
  -d '{"items":[{"product_id":1,"qty":2}]}' | jq

# poll status — saga moves pending → paid → shipped
curl -s localhost:8085/api/v1/orders/1 | jq .status
```

## Architecture

```
HTTP API ──► PG transaction (order + inventory + outbox)
                    │
              Outbox relay ──► Kafka (orders.events)
                    │
              Saga worker ◄── order.created
                    ├── mock payment ──► payment.completed
                    └── fulfillment ──► order.shipped
```

Patterns: **outbox**, **optimistic locking** on stock, **Idempotency-Key** (Redis), **saga** choreography.

See [docs/adr/001-outbox-pattern.md](docs/adr/001-outbox-pattern.md).

## API

| Method | Path | Notes |
|--------|------|-------|
| GET | `/api/v1/products` | list catalog |
| POST | `/api/v1/products` | seed / admin |
| POST | `/api/v1/orders` | `Idempotency-Key` header |
| GET | `/api/v1/orders/{id}` | order + items |

## Events

`order.created` · `payment.completed` · `order.shipped` · `order.cancelled`

## Stack

Go 1.25 · chi · PostgreSQL · Redis · Kafka (Redpanda) · [go-toolkit](https://github.com/ezhigval/go-toolkit)

Port **8085** · MIT
