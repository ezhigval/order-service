# ADR 001: Transactional Outbox for Order Events

**English** · [Русский](001-outbox-pattern.ru.md)

## Status
Accepted

## Context
Order creation must atomically reserve inventory, persist the order, and emit `order.created` to Kafka. Publishing directly inside the HTTP handler couples DB commits to broker availability and risks lost or duplicate events.

## Decision
Use the **transactional outbox** pattern:

1. Within the same DB transaction: reserve stock, insert order + items, insert row into `outbox`.
2. A background relay polls unpublished outbox rows and publishes to Kafka.
3. Mark rows `published_at` after successful publish.

Downstream saga steps (mock payment → ship) run in a Kafka consumer and publish follow-up events to the same topic.

## Consequences
- **Pros:** at-least-once delivery without dual-write races; API stays fast.
- **Cons:** relay adds seconds of latency; consumers must be idempotent.
- **Mitigation:** `Idempotency-Key` header + Redis cache; optimistic locking on inventory.

## Alternatives considered
- **Dual write (PG + Kafka in handler):** rejected — partial failures corrupt state.
- **Change Data Capture (Debezium):** heavier ops for portfolio scope; outbox is enough to demonstrate the pattern.
