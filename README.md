# Event-Driven Transaction System

Money transfers built the way payment systems need them: **no double charges, no lost events, no overdrafts**, even when clients retry, Kafka redelivers, or requests race each other.

**Java 21 · Spring Boot 3 · Apache Kafka · PostgreSQL · Flyway · Testcontainers · Docker**

![CI](https://github.com/Saiakhilachowdary/event-driven-transaction-system/actions/workflows/ci.yml/badge.svg)

> All data in this project is synthetic. It's a portfolio project and contains no real customer data or employer code.

## The problems it solves

| Problem | What goes wrong | How this project handles it |
|---|---|---|
| **Client retries** | A request times out, the client retries, and the customer is charged twice | **Idempotency keys**: the same `Idempotency-Key` always returns the original transfer. A DB unique constraint is the final guard. |
| **Dual write** | The app saves to the DB, then crashes before publishing to Kafka, so the event is lost forever | **Transactional outbox**: the event is written to an `outbox_events` table in the *same* DB transaction, then relayed to Kafka. |
| **Duplicate delivery** | Kafka delivers at least once, so a redelivered event moves money twice | **Idempotent consumer**: each event id is recorded in `processed_events` in the same transaction as the balance change. |
| **Race conditions** | Two transfers read the same balance and both succeed, overdrawing the account | **Row-level locks** (`SELECT … FOR UPDATE`), taken in a fixed order to prevent deadlocks. |
| **Poison messages** | One bad message blocks the topic or retries forever | **Retry topics with exponential backoff** plus a **dead-letter topic (DLT)**. Non-retryable errors skip straight to the DLT. |

## Architecture

```mermaid
flowchart LR
    C[Client] -- "POST /transfers<br/>Idempotency-Key" --> API[Transfer API]
    API -- "1 DB transaction:<br/>transaction + outbox row" --> DB[(PostgreSQL)]
    P[Outbox publisher] -- "poll, FOR UPDATE SKIP LOCKED" --> DB
    P -- publish --> K[[Kafka: transactions.created]]
    K --> L[Ledger consumer]
    L -- "lock rows, move money,<br/>record event id" --> DB
    L -. "transient error" .-> R[[retry topics<br/>1s, 2s, 4s]]
    R --> L
    L -. "non-retryable / attempts exhausted" .-> DLT[[dead-letter topic]]
    DLT --> H[DLT handler: log + mark FAILED]
```

### Life of a transfer

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Transfer API
    participant DB as PostgreSQL
    participant O as Outbox publisher
    participant K as Kafka
    participant L as Ledger consumer

    C->>A: POST /transfers (Idempotency-Key: abc)
    A->>DB: BEGIN; insert transaction PENDING; insert outbox event; COMMIT
    A-->>C: 202 Accepted {id, status: PENDING}
    O->>DB: claim unpublished events
    O->>K: publish TransactionCreated
    O->>DB: mark published
    K->>L: TransactionCreated
    L->>DB: BEGIN; lock txn + accounts; debit/credit; status COMPLETED; record event id; COMMIT
    C->>A: GET /transfers/{id}
    A-->>C: 200 {status: COMPLETED}
```

## API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/api/v1/transfers` | Header `Idempotency-Key` is required. Returns **202** for a new transfer, **200** + `Idempotent-Replayed: true` for a retry, **422** if the key is reused with a different body, **404** for an unknown account |
| `GET` | `/api/v1/transfers/{id}` | Status: `PENDING`, `COMPLETED` or `FAILED` (with a reason) |
| `GET` | `/api/v1/accounts/{id}` | Current balance |
| `GET` | `/actuator/health` | Health check |

```bash
curl -X POST http://localhost:8080/api/v1/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: 7f9c2b1e-demo" \
  -d '{"fromAccount":"ACC-1001","toAccount":"ACC-1002","amount":75.00}'
```

## Run it

**Prerequisites:** Docker Desktop. To run the tests outside Docker you also need Java 21 and Maven.

```bash
docker compose up --build -d
./scripts/demo.sh
```

The demo submits a transfer, **retries it with the same key**, and shows that the money moved exactly once.

| Service | URL |
|---|---|
| API | http://localhost:8080 |
| Kafka UI (browse topics, retry and DLT messages) | http://localhost:8090 |
| PostgreSQL | localhost:5432 (app / app) |

Seeded demo accounts: `ACC-1001` (1000.00), `ACC-1002` (500.00), `ACC-1003` (250.00), `ACC-1004` (0.00).

## Tests

```bash
mvn verify
```

The integration tests start **real PostgreSQL and Kafka in Docker** (Testcontainers), so they exercise the same infrastructure as production:

| Test | Proves |
|---|---|
| `transferIsAppliedAsynchronously` | Full path: API → outbox → Kafka → ledger → balances |
| `retryWithSameIdempotencyKeyDoesNotChargeTwice` | A client retry returns the original transfer; the account is debited once |
| `reusingKeyWithDifferentBodyIsRejected` | The same key with a different amount returns 422 |
| `insufficientFundsFailsWithoutMovingMoney` | Business rejection → FAILED, balances unchanged, no retries |
| `duplicateEventDeliveryIsAppliedOnce` | The same event delivered twice (directly and via Kafka) changes balances once |
| `concurrentTransfersNeverOverdrawAnAccount` | 20 parallel $10 transfers from a $100 account → exactly 10 succeed, balance ends at 0 |
| `malformedMessageGoesToDeadLetterTopic` | A poison message lands on the DLT instead of blocking the topic |
| `outboxIsFullyDrained` | Every outbox row gets published |

CI runs all of them, plus a Docker build, on every push.

## Design decisions

- **Why 202 Accepted instead of 200?** Money moves asynchronously. The API's promise is "your transfer is durably recorded and will be processed", not "it's done". Clients poll `GET /transfers/{id}`.
- **Why an outbox instead of publishing to Kafka directly?** You can't commit a DB transaction and a Kafka send atomically. The outbox makes the event part of the DB commit, and the publisher retries until Kafka has it. The result is at-least-once delivery, which the idempotent consumer turns into exactly-once *effects*.
- **Why lock the transaction row first?** Two copies of the same event can be processed concurrently. Locking the transaction row serialises them, and the second sees the status is no longer `PENDING`.
- **Why lock accounts in alphabetical order?** A→B and B→A transfers taking locks in opposite orders can deadlock. A fixed order makes that impossible.
- **Why is "insufficient funds" not an exception?** It's a valid business outcome. Retrying it would waste work, and dead-lettering it would mislabel it. It's recorded as `FAILED` with a reason.
- **Message key = source account.** All events for one account land on the same partition, so they're processed in order.

## Project structure

```
src/main/java/.../txn/
  api/           REST controller, problem+json error handling
  transaction/   Transaction entity, TransferService (idempotency + outbox write)
  outbox/        Outbox entity, publisher (poll -> Kafka)
  messaging/     Kafka consumer, retries/DLT, LedgerService (locks + balance changes)
  account/       Account entity and repository
src/main/resources/db/migration/   Flyway schema + synthetic seed data
src/test/java/                     Testcontainers integration tests
scripts/demo.sh                    End-to-end demo
```

## Possible extensions

- Debezium CDC in place of the polling publisher
- Kafka transactions (`read-process-write`) for consumer-side exactly-once
- Outbox cleanup job and metrics (lag, DLT count) exported to Prometheus
- A separate notification service consuming `transaction.completed` events
