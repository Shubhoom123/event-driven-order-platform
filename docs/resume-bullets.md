# Resume bullets

Every number below comes from a run on one MacBook Pro (Java 21, Spring Boot 4.1, Kafka 4.2, PostgreSQL 17, Docker). Add the chip and RAM next to it if you quote the figures.

## Bullets

- Designed an event-driven order platform (Java 21, Spring Boot, Kafka, PostgreSQL) with four services and an orchestrated saga: inventory reservation, payment, compensation on decline, a timeout sweeper, and a dead-letter queue with replay.
- Built delivery guarantees without distributed transactions: a transactional outbox with a polling relay, and idempotent consumers using an inbox table and unique constraints. Killed services with `kill -9` mid-flight and checked nine cross-database invariants afterward, with zero violations (run before the relay change below).
- Raised end-to-end saga throughput from 39 to 198 orders/s (12,000 orders, 10% declined) on one laptop. Found the cause with a backlog sampler (a single-threaded relay waiting on each send) and fixed it by batching sends, with all invariants still passing.

## How each was measured

| Claim | Source |
|---|---|
| 39.1 to 198.2 orders/s | `./scripts/load.sh 200 60`, empty Postgres and Kafka before each run, only `OutboxRelay` changed. Old relay: 12,001 orders in 306.9 s. New relay: 12,000 orders in 60.5 s. End to end means until every order is CONFIRMED or CANCELLED. |
| 246 s to 0.2 s drain | Same two runs: time between k6 finishing and the last order finishing. |
| Cause of the limit | `scripts/diag.sh` samples: orders outbox about 19,000 unpublished rows draining at about 70 rows/s, inventory and payment outboxes near 0, connection pool `pending` at 0. |
| Zero violations | `scripts/reconcile.sh`, nine checks, printed RECONCILE PASS on both runs. |
| Kill tests | `scripts/chaos.sh` ended in RECONCILE PASS after killing the inventory, payment and order services. These runs used the earlier per-message relay. After the batched relay went in, the kill test was started for the payment service but its result was not recorded, so it is not claimed. |

Do not claim: that the kill tests were rerun against the batched relay, a production throughput figure (this is one laptop), the k6 p95 as saga latency (it measures the HTTP accept only), or a limit of 198 orders/s (that was the offered rate; the real ceiling was not found).

## Interview questions

**Why a transactional outbox instead of publishing to Kafka directly?** Writing the order and sending the message are two systems, so one can succeed without the other. The outbox puts the message in the same Postgres transaction as the order; a relay publishes it afterward. The cost is at-least-once delivery, so consumers must tolerate duplicates.

**How do you handle duplicates?** Each consumer records the event id in an inbox table in the same transaction as its work (`ON CONFLICT DO NOTHING`), and the data has unique constraints (one reservation, payment or notification per order). The saga's status changes are guarded updates, which is why you see `ignored ... for order` log lines when a duplicate arrives.

**Why an orchestrated saga rather than choreography?** The order service owns the flow and can time out a stuck step, so the failure paths are in one place (ADR 0001). The cost is a central coordinator that knows every step.

**What limited throughput, and how did you find it?** The order service's relay sent one message and waited for its acknowledgment, about 14 ms each. I first guessed wrong twice (more consumer threads, then the saga step timeout) and both made no difference. A sampler showed only the order outbox backing up, with connection pools idle, which pointed at the relay. Batching the sends fixed it: 39 to 198 orders/s. My earlier runs on a busy machine were noisy, so I reran the old and new relay on the same empty setup before trusting the comparison.

**What would you do differently, and where did it break?** The 200 orders/s test didn't find the ceiling, so I'd push the rate higher next. I'd also run the chaos tests in CI, not only by hand, and make the sweeper timeout scale with queue depth, since a fixed 30 s timeout re-sends commands when the system is simply behind.

## Skills to list

Supported by this project: Apache Kafka, Spring Boot, PostgreSQL, Docker Compose, Testcontainers, Prometheus and Grafana, k6, GitHub Actions, event-driven architecture, saga and outbox patterns. If your resume lists tools this project didn't touch, only keep the ones another project backs up.
