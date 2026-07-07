# order-service

![Go](https://img.shields.io/badge/Go-1.25-00ADD8?logo=go&logoColor=white)
[![CI](https://github.com/ezhigval/order-service/actions/workflows/ci.yml/badge.svg)](https://github.com/ezhigval/order-service/actions/workflows/ci.yml)
![License](https://img.shields.io/badge/license-MIT-blue)
![Tier](https://img.shields.io/badge/tier-middle-5319e7)

**[English](README.md)** · Русский

Ядро e-commerce заказов с **transactional outbox**, событиями Kafka и mock-сагой оплата→отправка.

Показывает, как в реальном бэкенде связать склад, идемпотентность и асинхронные процессы — не игрушечный CRUD.

## Быстрый старт

```bash
make docker-up
# добавить товар
curl -s -X POST localhost:8085/api/v1/products \
  -H 'Content-Type: application/json' \
  -d '{"sku":"W-01","name":"Widget","stock":100,"price_cents":990}' | jq

# создать заказ (Idempotency-Key опционален, но лучше указать)
curl -s -X POST localhost:8085/api/v1/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-001' \
  -d '{"items":[{"product_id":1,"qty":2}]}' | jq

# проверить статус — сага идёт pending → paid → shipped
curl -s localhost:8085/api/v1/orders/1 | jq .status
```

## Архитектура

```
HTTP API ──► PG transaction (order + inventory + outbox)
                    │
              Outbox relay ──► Kafka (orders.events)
                    │
              Saga worker ◄── order.created
                    ├── mock payment ──► payment.completed
                    └── fulfillment ──► order.shipped
```

Паттерны: **outbox**, **optimistic locking** на остатках, **Idempotency-Key** (Redis), хореографическая **saga**.

См. [docs/adr/001-outbox-pattern.ru.md](docs/adr/001-outbox-pattern.ru.md).

## API

| Метод | Путь | Примечания |
|--------|------|------------|
| GET | `/api/v1/products` | каталог |
| POST | `/api/v1/products` | seed / admin |
| POST | `/api/v1/orders` | заголовок `Idempotency-Key` |
| GET | `/api/v1/orders/{id}` | заказ + позиции |

## События

`order.created` · `payment.completed` · `order.shipped` · `order.cancelled`

## Стек

Go 1.25 · chi · PostgreSQL · Redis · Kafka (Redpanda) · [go-toolkit](https://github.com/ezhigval/go-toolkit)

Порт **8085** · MIT
