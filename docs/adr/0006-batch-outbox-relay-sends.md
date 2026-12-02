# 6. Batch the outbox relay's Kafka sends

## Context
The relay read up to 100 unpublished outbox rows, then sent each one and waited for its acknowledgment before the next. With `acks=all` and `linger.ms=5` each send took about 14 ms, so a relay published roughly 70 rows/s. An order produces about four rows in the order service, so the saga finished about 39 orders/s end to end while the API accepted 200/s. The order outbox grew to about 19,000 unpublished rows during a 200 orders/s run, while the inventory and payment outboxes stayed near zero. Connection pools never queued (`pending` stayed 0) and the services were not CPU-bound.

## Options
1. Send the whole batch, then wait for all acks (chosen).
2. More consumer threads per service. Tried: slower (25.4 orders/s), because the relay was the limit, not the consumers.
3. Raise the saga step timeout. Tried: no gain. The sweeper's duplicate commands were a side effect of the backlog, not its cause.
4. Several relay instances. Not tried: more moving parts, and per-key ordering would need care.

## Decision
Option 1. `publishBatch` calls `kafka.send` for every row, then waits on all the futures, then marks the rows published in the same transaction.

## Consequences
- Same-key records stay in order: one idempotent producer, and the client keeps ordering per partition even with several requests in flight.
- Delivery is still at-least-once. If a send fails, the transaction rolls back and the whole batch is retried, so a consumer can see a message twice. Inbox tables and unique constraints already absorb that.
- 39.1 to 198.2 orders/s on the same machine and empty data. The comparison changed only this class.

## Revisit when
The relay becomes the limit again at a higher rate, or per-batch retries start causing visible duplicate load. Next options: raise `linger.ms` and `batch.size`, or run a relay per partition range.
