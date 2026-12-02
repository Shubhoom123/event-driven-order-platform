# Event-Driven Order Processing Platform

Order, Inventory, Payment and Notification services coordinating through Kafka with a transactional outbox. Java 21, Spring Boot 4.1, Kafka (KRaft), PostgreSQL.

Status: all phases built and verified on a laptop: outbox, idempotent consumers, orchestrated saga with compensation and timeout sweeper, DLQ with replay, tracing and metrics, failure injection, load test. Design: [docs/](docs/00-requirements.md), [decisions](docs/adr), [roadmap](docs/ROADMAP.md).

## Run (Java 21, Maven, Docker)

```bash
docker compose up -d
mvn -B verify && mvn -q install -DskipTests
mvn -pl inventory-service spring-boot:run    # terminal 1
mvn -pl order-service spring-boot:run        # terminal 2

curl -i -X POST localhost:8091/orders -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"customerId":"c-1","items":[{"sku":"SKU-1","quantity":2}],"amountCents":2599,"currency":"USD"}'
docker compose exec postgres psql -U postgres -d orders -c "select id, type, published_at from outbox"
```

Expect `201`; the same call again returns `200` with the same `orderId`; inventory logs the `ReserveInventory` message; both outbox rows have `published_at` set.

`mvn verify` also runs `OutboxTest` (order-service) and `InventoryIdempotencyTest` (inventory-service), `PaymentIdempotencyTest` (payment-service) with Testcontainers: Docker must be running; allow a minute or two.

## Failed messages

A consumer retries a failing message 3 times (1 s apart) on the same partition, then parks it in `<topic>.dlq`. Retries are blocking on purpose: non-blocking retry topics would reorder events for the same order. After fixing the cause, replay a DLQ (replays only what is new since the last run):

```
curl -X POST 'localhost:8092/admin/dlq/replay?topic=inventory.commands'
```

## Observability

`docker compose up -d` also starts Prometheus (http://localhost:9090) and Grafana (http://localhost:3000, dashboard "Order platform"). Services expose `/actuator/prometheus` on 8091 (order), 8092 (inventory), 8093 (payment). Every order carries one trace id: send `X-Trace-Id` or let the order service generate it; it is stored in the outbox, sent as a Kafka header, and appears in the log line of every service that handles the order (`[trace-id]` after the level).

## Run everything and smoke-test it

```
docker compose up -d
docker exec -i $(docker ps -qf name=postgres) psql -U postgres -c "CREATE DATABASE payments;" -c "CREATE DATABASE notifications;"   # only if the volume predates these
mvn -B install -DskipTests
mvn -pl order-service spring-boot:run          # one terminal each: order 8091,
mvn -pl inventory-service spring-boot:run      # inventory 8092, payment 8093,
mvn -pl payment-service spring-boot:run        # notification 8094
mvn -pl notification-service spring-boot:run
./scripts/smoke.sh
```

The smoke script places a normal order (expects CONFIRMED, stock sold, customer notified), an order whose payment is declined (expects CANCELLED, stock released, customer notified), and a repeated request with the same `Idempotency-Key` (expects the same order back).

## Failure injection and load test

```
./scripts/chaos.sh 300 inventory-service   # kill -9 one service mid-flight, restart it, reconcile
./scripts/load.sh 200 60                   # k6 at 200 orders/s for 60 s, wait for the saga, reconcile
```

Both finish with `scripts/reconcile.sh`, which checks nine cross-database invariants (no confirmed order without a charge, committed stock and a notification; no cancelled order that was charged, still holds stock or lacks a notification; no stuck orders; stock adds up). `load.sh` needs k6 (`brew install k6`).

### Results (one MacBook Pro running 4 JVMs, Postgres, Kafka and k6; empty database before each run)

200 orders/s for 60 s, 12,000 orders, 10% declined at payment:

| Outbox relay | End-to-end rate | Time to finish after k6 stopped | k6 p95 (HTTP accept) | Reconcile |
|---|---|---|---|---|
| One send, then wait for its ack | 39.1 orders/s | 246 s | 13.6 ms | PASS |
| Whole batch sent, then wait ([ADR 0006](docs/adr/0006-batch-outbox-relay-sends.md)) | 198.2 orders/s | 0.2 s | 5.7 ms | PASS |

End-to-end rate is orders created divided by the time until the last one reached CONFIRMED or CANCELLED. The k6 latency only covers the HTTP request that accepts the order, so it says nothing about saga speed.

What the numbers do not show: the ceiling. At 200 orders/s the system kept up, so the true limit is higher and untested. It is one laptop, not a production-sized setup.

Tuning that did not help, measured and reverted: six consumer threads per service (slower: 25.4 orders/s, with the API starved). A 10-minute saga step timeout made no difference once the relay was the known bottleneck. Earlier runs on a busy machine (other containers running, large database) gave 19 to 25 orders/s, so close other workloads before benchmarking.
