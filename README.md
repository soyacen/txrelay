# txrelay

Transactional outbox and durable inbox for Go, with MySQL and PostgreSQL storage and support for Kafka, AMQP 1.0, NATS JetStream, and Redis Streams.

Use txrelay to publish CloudEvents from a database transaction and process incoming events from a durable local queue.

1. Your application updates its business tables and enqueues an event in the same transaction.
2. An Outbox worker publishes the committed event to the broker.
3. The broker consumer commits a receipt to the Inbox before acknowledging delivery or marking the offset.
4. An Inbox worker invokes the registered handler. The handler can update local tables and enqueue follow-up events in the same transaction.

## Requirements

This checkout requires Go 1.27. The core, database adapters, and broker adapters are separate Go modules.

| Database | Adapter import suffix | Schema | Driver setup |
| --- | --- | --- | --- |
| MySQL 8 with InnoDB | `persistence/mysql` | [MySQL DDL](persistence/mysql/schema.sql) | Register `github.com/go-sql-driver/mysql` and use `parseTime=true&loc=UTC` in the DSN. |
| PostgreSQL 16+ | `persistence/postgressql` | [PostgreSQL DDL](persistence/postgressql/schema.sql) | Register `github.com/jackc/pgx/v5/stdlib` and include the application schema in `search_path`. |

| Broker | Adapter import suffix | Outbox handler | Consumer constructor |
| --- | --- | --- | --- |
| Kafka | `protocol/kafka_sarama` | `producer.Topic(topic)` | `kafka_sarama.NewGroup` |
| AMQP 1.0 | `protocol/amqp` | `producer.Outbox()` | `amqp.NewConsumer` |
| NATS JetStream | `protocol/nats_jetstream` | `producer.Outbox()` | `nats_jetstream.NewConsumer` |
| Redis Streams | `protocol/redis_stream` | `producer.Outbox()` | `redis_stream.NewConsumer` |

Prefix each import suffix with `github.com/soyacen/txrelay/`.

## Quick start

### 1. Add the modules and apply the schema

For a local checkout at `../txrelay` relative to your application's `go.mod`, add the core and the adapters you use. The following example selects PostgreSQL and Kafka.

```go
require (
    github.com/soyacen/txrelay v0.0.0
    github.com/soyacen/txrelay/persistence/postgressql v0.0.0
    github.com/soyacen/txrelay/protocol/kafka_sarama v0.0.0
)

replace github.com/soyacen/txrelay => ../txrelay
replace github.com/soyacen/txrelay/persistence => ../txrelay/persistence
replace github.com/soyacen/txrelay/persistence/postgressql => ../txrelay/persistence/postgressql
replace github.com/soyacen/txrelay/protocol/kafka_sarama => ../txrelay/protocol/kafka_sarama
```

Apply the selected adapter's schema alongside your business tables. In each service, give the adapter and your repositories the same `*sqlx.DB` so they can share the transaction carried in the context.

### 2. Enqueue an event in the business transaction

This example uses PostgreSQL and imports `github.com/cloudevents/sdk-go/v2`, `github.com/soyacen/txrelay/persistence/postgressql`, and `github.com/soyacen/txrelay/sqltx`. Open `db` with `sqlx.ConnectContext(ctx, "pgx", dsn)` after registering the driver.

```go
store := postgressql.NewStore(db)
err := sqltx.WithTx(ctx, db, func(ctx context.Context) error {
    tx, _ := sqltx.TxFromContext(ctx, db)
    if _, err := tx.ExecContext(ctx,
        "UPDATE orders SET status = $1 WHERE id = $2", "paid", orderID,
    ); err != nil {
        return err
    }

    event := cloudevents.NewEvent()
    event.SetSource("/orders")
    event.SetID(eventID)
    event.SetType("orders.paid.v1")
    if err := event.SetData(cloudevents.ApplicationJSON, map[string]string{
        "orderId": orderID,
    }); err != nil {
        return err
    }

    return store.Enqueue(ctx, &event, []byte(orderID))
})
```

Use a stable ordering key such as the order ID for related events. For MySQL, use `mysql.NewStore(db)`, open the connection with the `mysql` driver, and use `?` placeholders in the update.

### 3. Wire the workers and consumer

- **Publisher.** Construct the broker producer and pass its Outbox handler from the table to `txrelay.NewWorker(store.Outbox(), publish, options)`.
- **Receiver.** Create `inbox := store.Inbox(consumerName)` using the receiving service's database pool. Use the same consumer name across replicas of the same logical consumer. Register handlers with `txrelay.NewRegistry(handlers...)` and pass `txrelay.Receiver{Store: inbox, Handlers: registry}` to the broker consumer constructor.
- **Handler worker.** Create it with `txrelay.NewWorker(inbox, registry.Handle, options)`. Each handler implements `EventTypes() []string` and `Handle(context.Context, *cloudevents.Event) error`.

Run each worker and the broker consumer with `Run(ctx)`. On shutdown, cancel their contexts and wait for the loops to exit, then close the broker clients and database pools. If your application owns the worker schedule, call `Drain` and `Reconcile` directly.

Inside a handler, retrieve its Inbox transaction with `sqltx.TxFromContext(ctx, db)` for business writes. Pass the same context to `store.Enqueue` to save follow-up events. A handler error rolls back local effects and schedules a retry according to the worker's retry policy. External calls need their own idempotency key or a durable local task. Use `sqltx.AfterCommit` for best-effort notifications such as waking a worker that can recover independently.

Nested `sqltx.WithTx` calls on the same pool share one transaction. If a nested call fails, panics, or observes cancellation, the whole transaction rolls back even when the outer handler catches the failure. Wait for any child goroutines before returning. Commit notifications can be registered concurrently. A panic in one notification is logged and the remaining notifications still run.

## Broker configuration

- **Kafka.** Build the publisher with `kafka_sarama.NewProducer`. Keep consumer group IDs stable and route each ordering key to a stable topic partition.
- **AMQP 1.0.** Build the publisher with `amqp.NewProducer`. Set the broker URL and link address in `amqp.Config`. For RabbitMQ 4.x, create durable queues, exchanges, and bindings ahead of time. A consumer can use `/queues/orders` and a producer can use `/exchanges/domain-events/orders` or `/queues/orders`. Use `amqps://` and configure `TLSConfig` when using a private CA. The receiver's database account needs access to `inbox_streams` for keyed receipts.
- **NATS JetStream.** Build the publisher with `nats_jetstream.NewProducer` using the stream and publish subject. Precreate the stream and a durable pull consumer with explicit acknowledgments, `MaxAckPending=1`, and `MaxDeliver=-1`. Set `AckWait` above the time needed to commit and acknowledge an Inbox receipt. Keep stream and durable consumer names stable across restarts and replicas. Configure TLS and authentication through the connection options.
- **Redis Streams.** Use Redis 6.2 or later. Pass an application-owned `go-redis/v9` client to `redis_stream.NewProducer(client, "orders")` and `redis_stream.NewConsumer(client, redis_stream.ConsumerConfig{Stream: "orders", Group: "billing", Consumer: replicaName}, receiver)`. The producer creates the stream on first publish. The consumer automatically creates a missing stream and group when it starts. `GroupStartID` defaults to `0-0`; set it to `$` to start after existing entries when creating a new group. Keep the group and Inbox name stable across replicas and give each running replica a distinct Redis consumer name. `ClaimIdle` defaults to 30 seconds and must exceed `MessageTimeout`, which defaults to 10 seconds. Allow enough time to persist and acknowledge each delivery. Configure finite client I/O timeouts and set `ContextTimeoutEnabled: true` to honor command context deadlines. Close the client after the consumer and workers exit.

## Delivery and ordering

The broker adapters use at-least-once delivery. A publish can repeat if the broker confirms the send and the Outbox worker fails to record completion. A delivery can also repeat after the receiver commits its Inbox receipt. Retain receipts for the full replay horizon so deliveries with the same consumer name, CloudEvents source, and event ID reuse their original receipt. Kafka and JetStream also deduplicate by broker position.

Outbox writes serialize per key. The Inbox processes one outstanding receipt at a time per consumer, broker destination, partition, and key. Different keys can run concurrently after receipt commit, and unkeyed receipts run independently.

| Broker | Inbox ordering |
| --- | --- |
| Kafka | Partition offset. |
| AMQP 1.0 | Database commit order per queue and key. Concurrent delivery and redelivery can change the order relative to publication. |
| NATS JetStream | Stream sequence across subjects. A durable pull consumer permits one unconfirmed delivery across replicas that share it. |
| Redis Streams | Database commit order per stream and key. A later stream entry can commit before an earlier entry is reclaimed. |

## Recovery

`Worker.Reconcile` recovers expired claims, reports pending, leased, and dead counts and the oldest enqueue time in the queue, and calls `Options.ReconcileBusiness` when configured. Make that callback idempotent so it can run on any replica. A confirmed send can finalize after the worker deadline while its original Outbox lease is still valid.

A dead event blocks subsequent events for its key. Use the database adapter's queue methods to inspect and resolve dead letters.

`Stats`, `Dead`, `RetryDead`, and `SkipDead` participate in the caller's transaction on the same pool. A rollback also undoes the requested replay or skip. Use a lease of at least one millisecond and longer than the attempt timeout. Keep each delivery's token paired with its original row ID.

- List dead letters with `Queue.Dead(ctx, afterID, limit)`. Start at ID zero and use the last ID as the cursor for the next page.
- Inspect the event identity, failure reason, broker position, and replay eligibility. Fix the cause and call `Queue.RetryDead(ctx, id)` with the local row ID to retry a replayable event with its original identity and order.
- Call `Queue.SkipDead(ctx, id)` with the reviewed local row ID to release the key and let later events proceed.

Malformed receipts retain the protocol, destination, any available broker sequence, and a reason code. Redelivery of a malformed AMQP or Redis Streams message can create another diagnostic receipt.

With Redis Streams, keep entries long enough for every intended group to acknowledge them, including the expected outage and recovery window. `XACK` follows Inbox persistence, including for invalid events recorded as diagnostic receipts. Deliveries remain pending when Inbox persistence fails, and the CloudEvents Redis Streams consumer uses `XAUTOCLAIM` with the returned cursor to recover idle deliveries. Redis 7 and later return IDs of trimmed or deleted pending entries encountered during recovery, which the adapter logs. A Redis publish acknowledgment confirms server acceptance. Configure Redis persistence and replication for your durability requirements.

## CloudEvents format and limits

The adapters publish CloudEvents 1.0 as structured JSON and also accept binary CloudEvents. AMQP carries the binary ordering key in the `txrelay-ordering-key` application property. JetStream carries it as unpadded standard Base64 in the `Txrelay-Ordering-Key` header. The SDK extracts W3C trace context separately from the CloudEvent.

AMQP and Redis Streams accept an absent ordering key. A supplied key must contain 1 to 512 bytes. AMQP requires a binary key and accepts Data sections or a single string or binary Value body. Unsupported bodies and malformed keys produce diagnostic receipts.

Structured envelopes must have unique attribute names and may contain at most one of `data` and `data_base64`. Declared JSON payloads must contain valid UTF-8 JSON. Invalid events become diagnostic Inbox receipts. MySQL stores the structured envelope as `LONGBLOB` to preserve JSON numbers outside its native JSON precision and range. PostgreSQL stores it as `json`.

JetStream allows the ordering key header to be absent. A present header must contain a single canonical Base64 value encoding 1 to 512 bytes. Malformed keys and events are recorded as invalid Inbox receipts and acknowledged after persistence. Binary CloudEvents with non-JSON or unspecified content types use `data_base64` in the stored envelope to preserve the original bytes.

Redis Streams uses the CloudEvents binding from [cloudevents_redis_streams](https://github.com/soyacen/cloudevents_redis_streams). Structured entries contain `content-type` (`application/cloudevents+json`) and `data` (the complete CloudEvents envelope). Binary entries use `ce_*` fields for CloudEvents attributes and extensions, `content-type` for the event data content type, and `data` for the original payload. Both modes support the optional `txrelay-ordering-key` field carrying raw key bytes and the optional `traceparent` and `tracestate` fields carrying W3C trace context.

| Field | Limit |
| --- | ---: |
| CloudEvents source | 1,024 bytes |
| CloudEvents ID and type | 512 bytes each |
| Outbox ordering key | 512 bytes, required |
| Inbox consumer name | 128 bytes |

## Release

On GitHub, open **Actions → Release Go modules → Run workflow** on the default
branch and enter a version such as `v0.1.0`. You can also run
`gh workflow run release.yml -f version=v0.1.0`.

The workflow updates txrelay module requirements in each submodule and
runs the tests. It pushes the release commit, the root tag (such as `v0.1.0`),
and each public submodule tag (such as `protocol/kafka_sarama/v0.1.0`) together.
It then publishes one GitHub Release from the root tag. The integration module
gets the dependency update and has no release tag.

If publishing the GitHub Release fails after the push, rerun the workflow for
the same version. The workflow token needs permission to push to the default
branch and create tags under the repository's rules.

## Tests

Run these commands from the repository root. Each adapter has its own module, so the root test command covers the core packages.

```sh
go test ./...
(cd persistence && go test ./...)
(cd persistence/mysql && go test ./...)
(cd persistence/postgressql && go test ./...)
(cd protocol/kafka_sarama && go test ./...)
(cd protocol/amqp && go test ./...)
(cd protocol/nats_jetstream && go test ./...)
(cd protocol/redis_stream && go test ./...)
(cd internal/integration && go test ./...)
```

Set the corresponding environment variables to enable integration tests against disposable services.

| Service | Environment variables |
| --- | --- |
| MySQL 8.4 | `TXRELAY_TEST_MYSQL_DSN` |
| PostgreSQL 16 | `TXRELAY_TEST_POSTGRES_DSN` |
| Kafka | `TXRELAY_TEST_KAFKA_BROKERS` |
| RabbitMQ 4.x | `TXRELAY_TEST_AMQP_URL` and `TXRELAY_TEST_RABBITMQ_URL` with management API credentials for the default vhost |
| NATS Server 2.12 with JetStream | `TXRELAY_TEST_NATS_URL` |
| Redis Streams (verified on 6.2.24, 7.2.17, and 8.10.2) | `TXRELAY_TEST_REDIS_URL`, for example `redis://127.0.0.1:6379/0` |

Database fixtures create and drop temporary MySQL databases or PostgreSQL schemas. Broker fixtures create and remove temporary topics, queues, exchanges, or streams.
