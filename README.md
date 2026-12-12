# Fulfil

Phase 0 defines the contracts. Runtime services begin in later phases.

## Architecture

```mermaid
flowchart LR
  W[Angular 19] -->|PKCE| K[Keycloak]
  W -->|HTTPS and SSE| T[Traefik]
  T -->|TLS ready and rate limited| B[Web BFF]
  B --> O[Order]
  B --> R[Order read]
  B --> I[Inventory]
  B -->|health| P[Payment]
  O -->|HTTP| P
  O <--> Q[Kafka KRaft]
  I <--> Q
  P <--> Q
  Q --> R
  Q --- S[Schema Registry]
  O --> D1[(Orders PG)]
  I --> D2[(Stock PG)]
  P --> D3[(Payments PG)]
  R --> D4[(MongoDB)]
  A[All five services] -->|catalog checks KV| C[Consul]
  A -->|JWKS| K
  A --> H[OTel Collector]
  H --> X[Tempo]
  M[Prometheus] -->|scrape| H
  G[Grafana] --> X
  G --> M
```

Each service registers a health check, resolves peers via Consul and deregisters on shutdown.
BFF and backends validate Keycloak JWTs via JWKS. Realm users customer and admin have ROLE_CUSTOMER and ROLE_ADMIN respectively.
The order service prices items from the same versioned Consul catalog as inventory.
Propagate W3C traceparent and tracestate over HTTP and Kafka. Derive and log X-Correlation-ID from the trace ID.

## Read your writes

1. Open the authenticated SSE stream before loading the list and buffer incoming views.
2. Merge the list and buffered views by orderId, retaining the highest version.
3. Submit with a fresh Idempotency-Key and reuse it on transport retries.
4. The 202 receipt supplies orderId and version for an optimistic PENDING entry.
5. Never overwrite an authoritative view with a receipt.
6. SSE replaces optimistic entries at equal or higher version and advances real views only on newer versions.
7. Resume with Last-Event-ID after backoff and deduplicate timeline entries by orderId and version.
8. On 410 discard the cursor and repeat steps 1 and 2.

Order read stores the order.events feed and projection in one Mongo transaction with a unique eventId.
The stateless BFF relays that feed over SSE. Cursors track offsets per partition and are bound to the principal.

## Kafka

Kafka 3.8+ in KRaft mode. All base topics have six fixed partitions and delete retention.
Use RF 1 locally and RF 3 with min ISR 2 in production. Producers use acks=all and idempotence.

| Topic | Retention | Producer | Consumer groups | Payload |
|---|---|---|---|---|
| order.events | unlimited | order | read, payment | OrderCreated, OrderProgressed, OrderConfirmed, OrderCancelled, SagaStuck |
| inventory.commands | 7 days | order | inventory | ReserveInventory, ReleaseInventory |
| inventory.events | 7 days | inventory | order | InventoryReserved, InventoryRejected, InventoryReleased, InventoryReleaseFailed |
| payment.events | 7 days | payment | order | PaymentCompleted, PaymentFailed |
| chaos.events | 90 days | web-bff | read | ChaosChanged |

Key = UTF-8 orderId = aggregateId. Reserve the nil UUID for global chaos audits with no saga.
Use UUID eventId per logical message, UUID sagaId per saga and UTC occurredAt.
Order version starts at 1 and equals timeline length. Each order event contains the full snapshot.
Commands carry the issuing version and replies echo it. Chaos version counts config changes.
Register fulfil.v1.Envelope under each base topic's `<topic>-value` subject using Confluent Protobuf and BACKWARD compatibility.
The optional Transition.reason field illustrates adding tag 3 to a writer with only tags 1 and 2.

For each group and source use `<topic>.<group>.retry.1`, `.retry.2`, `.retry.3` (1s, 10s, 60s delays, 7 days retention)
and `<topic>.<group>.dlq` (30 days), all six partitions. Preserve key, raw bytes, trace and source coordinates.
Forward durably before committing source offsets. Quarantine undecodable bytes directly. Retry workers never pause the main topic.
Commit inbox uniqueness and business updates together. Ignore stale snapshots and recover missing timeline entries from newer ones.

Write outbox rows with business changes. Poll only the earliest unpublished row per aggregate using
`SELECT ... FOR UPDATE SKIP LOCKED` with a predecessor exclusion. Mark sent after broker ack.
A crash can repeat eventId. Debezium CDC is the production upgrade path.

## CreateOrderSaga

```mermaid
stateDiagram-v2
  [*] --> PENDING
  PENDING --> INVENTORY_RESERVED
  PENDING --> CANCELLED_OUT_OF_STOCK
  PENDING --> COMPENSATING
  INVENTORY_RESERVED --> PAYMENT_PENDING
  INVENTORY_RESERVED --> COMPENSATING
  PAYMENT_PENDING --> PAYMENT_COMPLETED
  PAYMENT_PENDING --> COMPENSATING
  PAYMENT_COMPLETED --> CONFIRMED
  COMPENSATING --> COMPENSATING
  COMPENSATING --> CANCELLED_PAYMENT_FAILED
  COMPENSATING --> COMPENSATION_FAILED
  CONFIRMED --> [*]
  CANCELLED_OUT_OF_STOCK --> [*]
  CANCELLED_PAYMENT_FAILED --> [*]
  COMPENSATION_FAILED --> [*]
```

| From | Trigger | To | Atomic effects |
|---|---|---|---|
| New | POST | PENDING | Order, saga, receipt, OrderCreated, ReserveInventory |
| PENDING | InventoryReserved | INVENTORY_RESERVED | OrderProgressed |
| PENDING | InventoryRejected | CANCELLED_OUT_OF_STOCK | OrderCancelled |
| INVENTORY_RESERVED | Dispatch | PAYMENT_PENDING | OrderProgressed, persist HTTP work |
| PAYMENT_PENDING | PaymentCompleted | PAYMENT_COMPLETED | OrderProgressed |
| PAYMENT_COMPLETED | Finalize or deadline | CONFIRMED | OrderConfirmed |
| PENDING, INVENTORY_RESERVED | Deadline | COMPENSATING | OrderProgressed, ReleaseInventory |
| PAYMENT_PENDING | PaymentFailed, open circuit, timeout or exhausted HTTP attempts | COMPENSATING | OrderProgressed, ReleaseInventory |
| COMPENSATING | Current release failed or expired, attempts left | COMPENSATING | Schedule next ReleaseInventory |
| COMPENSATING | InventoryReleased | CANCELLED_PAYMENT_FAILED | OrderCancelled |
| COMPENSATING | Failure or expiry at limit | COMPENSATION_FAILED | SagaStuck, increment saga_compensation_failed_total |

Lock the saga row. Discard duplicates and superseded replies before transition validation. Other illegal transitions throw.
Every state change appends one timeline entry and increments version. Release retries keep version and increment attempt.
ShedLock recovery scans expired nonterminal rows every recoveryMs and applies the table. Retry delay doubles from backoffMs.
Release is idempotent and fences future reserves even if it arrives first. A fresh release attempt gets a fresh reply.
The fixed cancellation vocabulary also covers uncertain reserve timeouts after release. Preserve the actual reason.
PaymentCompleted represents a durable authorization. Payment consumes terminal order snapshots to capture on confirmation
or void on cancellation or stuck, fencing late authorizations even when cancellation arrives first.

### Success

```mermaid
sequenceDiagram
  BFF->>Order: POST /orders
  Order->>Order: Commit PENDING and outbox
  Order-->>BFF: 202 orderId and version
  Order->>Kafka: OrderCreated and ReserveInventory
  Kafka->>Inventory: ReserveInventory
  Inventory->>Kafka: InventoryReserved
  Kafka->>Order: InventoryReserved
  Order->>Kafka: OrderProgressed twice
  Order->>Consul: Resolve healthy payment
  Order->>Payment: POST /payments with sagaId key
  Payment-->>Order: Durable decision
  Payment->>Kafka: PaymentCompleted
  Kafka->>Order: PaymentCompleted
  Order->>Kafka: OrderProgressed then OrderConfirmed
  Kafka->>Read: Order snapshots
  Read-->>BFF: Versioned feed
```

### Payment failure

```mermaid
sequenceDiagram
  Order->>Payment: POST /payments after reservation
  alt Declined
    Payment->>Kafka: PaymentFailed
    Kafka->>Order: PaymentFailed
  else Timeout
    Order->>Order: Close payment step
  end
  Order->>Kafka: OrderProgressed and ReleaseInventory
  Kafka->>Inventory: ReleaseInventory
  Inventory->>Inventory: Restore stock once
  Inventory->>Kafka: InventoryReleased
  Kafka->>Order: InventoryReleased
  Order->>Kafka: OrderCancelled
  Kafka->>Payment: Void any late authorization
```

## Consul KV

Each row is a JSON document. Watch by blocking index, validate before atomic replacement and retain the last valid settings.
Rebuild affected Resilience4j entries on change. Existing calls keep their original limits.

| Key | Initial value |
|---|---|
| config/order-service/data | `{"payment":{"failureRateThreshold":50,"slowCallDurationThresholdMs":1500,"window":10,"minimumCalls":5,"coreThreads":4,"maxThreads":8,"queueCapacity":16,"timeLimitMs":2000,"retryAttempts":2,"jitter":0.5},"saga":{"pendingMs":5000,"inventoryReservedMs":2000,"paymentPendingMs":6000,"paymentCompletedMs":1000,"compensatingMs":3000,"recoveryMs":500,"backoffMs":250,"maxAttempts":4}}` |
| config/inventory-service/data | `{"inventory.latencyMs":0}` |
| config/payment-service/data | `{"payment.forceFail":0,"payment.latencyMs":0}` |
| config/order-read-service/data | `{"feedRetentionHours":24}` |
| config/web-bff/data | `{"chaos.enabled":false,"permitsPerDownstream":16,"timeoutMs":250}` |
| config/catalog/data | `{"version":1,"currency":"USD","pricesMinor":{"SKU-1":1200}}` |

Payment uses a dedicated thread pool. Retry only safe transient failures with jitter inside the time limit.
Chaos requires ROLE_ADMIN, enabled flag and non-prod profile. Atomically update injection keys and a pending audit
in Consul, log actor and values, then publish ChaosChanged. Reset zeros every injection.
