# inbox-outbox-demo

Outbox + Inbox patterns for reliable event processing, demonstrated locally with **DynamoDB Local** and **LocalStack Community** (EventBridge + SQS). No AWS account, no paid tier.

## What it shows

- **Outbox pattern**: an order and its outgoing event are written in a single `TransactWriteItems`. A pipe worker reads the DynamoDB stream and publishes to EventBridge. If the bus call fails after the row was marked `PUBLISHED`, the worker rolls the row back to `PENDING` so the next scan retries.
- **Inbox pattern with lease**: the payments consumer's `claim` is a conditional put on `eventId` with a 30-second lease. A row in `PROCESSING` past its `expiresAt` can be reclaimed (handles a worker crashing mid-process); a row in `PROCESSED` rejects forever; a row in `PROCESSING` within its lease leaves the SQS message on the queue for the original worker to finish.

```
 orders service ──► Orders + Outbox (TransactWriteItems)
                          │
                  DynamoDB Stream
                          │
                    pipe worker  ──►  EventBridge bus  ──►  Rule  ──►  SQS
                                                                          │
                                                            payments consumer
                                                                  │
                                                        Inbox (conditional put)
                                                                  │
                                                        charge customer (idempotent)
```

## Prerequisites

- Docker (Desktop or compatible)
- Node 20+
- pnpm

## Run it

```sh
pnpm install
pnpm up           # start DynamoDB Local + LocalStack
pnpm bootstrap    # create tables, event bus, rule, queue
pnpm dev          # run pipe worker + payments consumer
```

In another terminal:

```sh
pnpm order cus_alice 4200       # create an order
pnpm inspect                    # dump tables and queue depth
pnpm chaos:replay               # republish a published event - inbox rejects it
```

Tear down with `pnpm down` (drops the in-memory containers and their data).

## Tests

```sh
pnpm up && pnpm bootstrap   # if not already running
pnpm test                   # vitest run
```

Seven tests covering the invariants the patterns rely on:

- `orders.test.ts` - the order and outbox row land in the same `TransactWriteItems`
- `inbox.test.ts` - `claim` returns `claimed` once and `leased` while the lease is active; `processed` after `markProcessed`; `claimed` again once a lease expires
- `publish.test.ts` - `publish` is idempotent: a second call on the same outbox row returns `"skipped"` and does not republish
- `end-to-end.test.ts` - `createOrder` -> `publish` -> SQS -> `processEnvelope` (twice, second is `"duplicate"`)

Tests share the running DynamoDB Local + LocalStack containers and use UUIDs to stay isolated. They assume `pnpm bootstrap` has been run first.

## Failure scenarios to try

**Outbox: pipe dies before publishing.** Stop the pipe worker. Run `pnpm order`. The order row exists in the `Orders` table and the outbox row sits in `PENDING`. Restart the pipe and the event flows through. State is never lost because the order and the intent to publish were committed atomically.

**Inbox: duplicate delivery.** Run `pnpm chaos:replay` after a successful order. The same envelope arrives at SQS again. The payments consumer's conditional put on `eventId` fails, `claim` reads the existing row and returns `processed`, the message is logged as `duplicate`, deleted from the queue, and no second charge happens.

**Inbox: worker crash mid-process.** A worker that calls `claim` then crashes before `markProcessed` leaves the row in `PROCESSING` with an `expiresAt` 30 seconds out. Within the lease, redelivered copies of the message see `leased` and stay on the queue. After the lease expires, the conditional put succeeds again and the next worker picks up the work.

**Inbox bypass: manual fix + redrive.** Run `pnpm chaos:manual-fix <eventId>` after a successful order. The script deletes the inbox row (simulating an operator who clears the dedup entry to "force a retry") and re-publishes the event. The consumer's claim now succeeds because the inbox row is gone, the customer is charged a second time. The inbox protected the happy path; nothing protected the remediation path. The fix is operational, not algorithmic: any manual remediation that touches the same business entity must also write the inbox row, or go through the same handler the consumer uses.

## Two timers, one lease

The lease and the SQS visibility timeout are independent timers, and the relationship between them controls how the system recovers from a stuck worker.

- **Visibility timeout < lease.** A redelivered message arrives while the original worker still holds the lease. `claim` returns `leased`, the consumer leaves the message on the queue, SQS re-hides it. This is the safe case demonstrated by `chaos:stuck-claim`.
- **Visibility timeout > lease.** The lease expires before SQS redelivers, but no consumer has the message yet. The next redelivery succeeds cleanly and the new worker picks up the work.
- **Lease shorter than the handler's actual runtime.** Another worker can reclaim while the first is still doing the work. Both run the side effect. Set the lease comfortably above the longest expected handler time, or extend the lease with a heartbeat.
- **Visibility timeout shorter than the handler's actual runtime.** SQS redelivers while the original worker is still processing. With a sane lease, the second worker sees `leased` and backs off; without a lease (just a "have I seen this id" check), the second worker may run the handler concurrently with the first.

## Layout

```
src/
  shared/aws.ts          AWS SDK clients pointed at local endpoints
  shared/envelope.ts     event envelope type
  orders/service.ts      TransactWriteItems (Order + Outbox)
  pipe/worker.ts         DynamoDB stream -> EventBridge publisher
  payments/inbox.ts      claim (lease) and markProcessed
  payments/consumer.ts   SQS consumer with inbox dedup
  pipe/publish.ts        idempotent EventBridge publish with rollback
scripts/
  bootstrap.ts           create tables, bus, rule, queue
  create-order.ts        CLI for orders/service.ts
  inspect.ts             dump current state
  chaos-replay.ts        republish a published event
  chaos-stuck-claim.ts   pre-claim an inbox row, then exit (simulate crashed worker)
  chaos-manual-fix.ts    delete an inbox row and replay (simulate operator-driven retry)
```

## Notes on local fidelity

DynamoDB Local supports streams, but the in-memory mode trims aggressively, so the pipe worker uses `LATEST` iterators and refreshes shards on `TrimmedDataAccessException`. LocalStack Community covers the EventBridge + SQS path used here. EventBridge **Pipes** is a Pro-tier feature on LocalStack; this repo replaces it with the small `pipe/worker.ts` so the whole stack stays on free software.
