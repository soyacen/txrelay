# txrelay

Transactional Outbox and durable Inbox for MySQL 8 and PostgreSQL 16 or later.
Each broker adapter is a separate Go module.

| Broker | Go module | Outbox binding |
| --- | --- | --- |
| Kafka | `github.com/soyacen/txrelay/protocol/kafka_sarama` | `producer.Topic(topic)` |
| AMQP 1.0 | `github.com/soyacen/txrelay/protocol/amqp` | `producer.Outbox()` |
| NATS JetStream | `github.com/soyacen/txrelay/protocol/nats_jetstream` | `producer.Outbox()` |

## Set up a pipeline

1. Require the adapter module for your database and apply its schema alongside your business tables.

   | Database | Go module | Schema | `sqlx` driver |
   | --- | --- | --- | --- |
   | MySQL 8 InnoDB | `github.com/soyacen/txrelay/persistence/mysql` | [MySQL DDL](persistence/mysql/schema.sql) | `mysql` from `github.com/go-sql-driver/mysql`, with `parseTime=true&loc=UTC` |
   | PostgreSQL 16+ | `github.com/soyacen/txrelay/persistence/postgressql` | [PostgreSQL DDL](persistence/postgressql/schema.sql) | `pgx` from `github.com/jackc/pgx/v5/stdlib`, with the application schema on `search_path` |

2. Pass the same `*sqlx.DB` to your business repositories and the adapter's
   `NewStore`. Append each event inside the transaction that commits the business change.
3. Create an Outbox worker with `txrelay.NewWorker(store.Outbox(), publish, options)`,
   where `publish` is the broker binding from the table.
4. Create an Inbox with `store.Inbox(consumerName)`. Use the same name on replicas
   that share a logical consumer. Register handlers with `txrelay.NewRegistry`
   and pass `txrelay.Receiver{Store: inbox, Handlers: registry}` to the adapter.
   Run a worker with `txrelay.NewWorker(inbox, registry.Handle, options)`. The
   Inbox worker and handlers use the receiver service's database pool.
5. Run the workers and consumer using `Run(ctx)`. Cancel their contexts and wait
   for them to exit before closing the producer and database. Frameworks with
   their own scheduler can call `Drain` and `Reconcile` directly.

When developing from this checkout, configure the main module with Go replacements
for the root txrelay module and each selected adapter. See [MuonFlow's Go module](../go/go.mod)
for an example. AMQP uses an additional replacement for the CloudEvents binding.
Add it to the main module, adjusting the local path to the checkout.

```go
replace github.com/cloudevents/sdk-go/protocol/amqp/v2 => ../muonflow/txrelay/protocol/amqp/third_party/cloudevents-amqp
```

### Broker configuration

- Kafka uses `kafka_sarama.NewProducer` and `kafka_sarama.NewGroup`. Keep
  consumer-group IDs stable and route each key to a stable topic partition.
- AMQP uses `amqp.NewProducer` and `amqp.NewConsumer`, each with an `amqp.Config`
  containing the broker URL and link address. Create durable RabbitMQ 4.x queues,
  exchanges and bindings in advance. Use an address like `/queues/orders` for
  a consumer and `/exchanges/domain-events/orders` or `/queues/orders` for a
  producer. Use `amqps://` for production credentials and set `TLSConfig` for
  private certificate authorities. The consumer account needs access to the
  SQL `inbox_streams` table for keyed receipts.
- JetStream uses `nats_jetstream.NewProducer` with a stream and publish subject,
  and `nats_jetstream.NewConsumer` with a stream and durable consumer name.
  Precreate the stream and a pull consumer with explicit ack, `MaxAckPending=1`
  and unlimited delivery attempts (`MaxDeliver=-1`). Set `AckWait` above the
  time needed to persist a receipt and confirm it. Stream and consumer names
  should remain stable for the lifetime of the Inbox. Use connection options
  for TLS and authentication.

### Transactional producer

This PostgreSQL example uses `github.com/soyacen/txrelay/persistence/postgressql`
and `github.com/soyacen/txrelay/sqltx`. Register the driver with
`import _ "github.com/jackc/pgx/v5/stdlib"` and open the pool with
`sqlx.ConnectContext(ctx, "pgx", dsn)`. For MySQL, use `mysql.NewStore` and
replace the PostgreSQL placeholders with `?`. The same transaction functions
apply to both adapters.

```go
store := postgressql.NewStore(db)
err := sqltx.WithTx(ctx, db, func(ctx context.Context) error {
    tx, _ := sqltx.TxFromContext(ctx, db)
    if _, err := tx.ExecContext(ctx, "UPDATE orders SET status = $1 WHERE id = $2", "paid", orderID); err != nil {
        return err
    }
    event := cloudevents.NewEvent()
    event.SetSource("/orders")
    event.SetID(eventID)
    event.SetType("orders.paid.v1")
    if err := event.SetData(cloudevents.ApplicationJSON, map[string]string{"orderId": orderID}); err != nil {
        return err
    }
    return store.Enqueue(ctx, &event, []byte(orderID))
})
```

Wrap handler business writes in the Inbox transaction by looking up its transaction with `sqltx.TxFromContext(ctx, db)`. A handler can also enqueue downstream events using the same context. Handler errors roll back its local effects and schedule a retry. External calls need their own idempotency key or a durable local task. `sqltx.AfterCommit` is suitable for best-effort notifications such as waking an independently recoverable worker.

## Ordering and recovery

Outbox writes serialize per key. Inbox workers process one outstanding
receipt for each consumer, broker destination, partition and key. Kafka uses
the partition offset. JetStream uses the stream sequence across all subjects
of the stream. JetStream limits each durable pull consumer to one unconfirmed
message, including when multiple replicas share the consumer. Different keys
can run concurrently after receipt commit.

AMQP uses the database's commit order for each queue and key, so concurrent
deliveries and broker redelivery can change the order relative to publication.
Unkeyed receipts run independently. A dead event blocks its key. A replay
retains identity and order, and a skip releases the key.

All three brokers deliver at least once. A producer can repeat a confirmed
send if it fails to record its Outbox completion. A consumer can receive
another delivery after the Inbox commit. Keep receipts for the entire replay
horizon so the same consumer, CloudEvents source and event ID reuse the
original receipt. Kafka and JetStream also deduplicate by broker position.

`Worker.Reconcile` recovers expired claims, reports pending, leased and dead
counts and their oldest enqueue time, and calls the optional
`Options.ReconcileBusiness` callback. Use an idempotent callback that can run
on different replicas. A confirmed send can finalize after the worker
deadline while the original Outbox lease remains valid.

### Replay a dead letter

Inspect the event identity, failure reason and broker position from `Queue.Dead`. Once the cause is resolved, replay the selected row by its local ID. For example, a repair command for one failed Outbox event can use this flow.

```go
func replay(ctx context.Context, queue *postgressql.Queue, source, eventID string) error {
    var after uint64
    for {
        letters, err := queue.Dead(ctx, after, 100)
        if err != nil {
            return err
        }
        if len(letters) == 0 {
            return fmt.Errorf("dead letter %s/%s not found", source, eventID)
        }
        for _, letter := range letters {
            if letter.Replayable && letter.EventSource == source && letter.EventID == eventID {
                return queue.RetryDead(ctx, letter.ID)
            }
            after = letter.ID
        }
    }
}
```

For deliberate skips, call `Queue.SkipDead(ctx, id)` with the reviewed local row
ID. Malformed records retain the protocol, destination, any broker sequence
and a reason code. The same malformed AMQP message can produce another
diagnostic receipt after redelivery.

The adapters send CloudEvents 1.0 as structured JSON and accept structured
and binary CloudEvents. AMQP carries binary ordering keys in the
`txrelay-ordering-key` application property. JetStream carries a raw standard
Base64 key in the `Txrelay-Ordering-Key` header. The SDK extracts the standard
W3C trace context separately from the CloudEvent. Source, ID and type are
limited to 1024, 512 and 512 bytes respectively. Outbox keys are required and
limited to 512 bytes. Inbox consumer names are limited to 128 bytes.

## Tests

Run `make test-go` from MuonFlow. The independent integration module is in
`internal/integration`. Set the following environment variables to enable
tests against disposable services.

| Service | Environment |
| --- | --- |
| MySQL 8.4 | `TXRELAY_TEST_MYSQL_DSN` |
| PostgreSQL 16 | `TXRELAY_TEST_POSTGRES_DSN` |
| Kafka | `TXRELAY_TEST_KAFKA_BROKERS` |
| RabbitMQ 4.x | `TXRELAY_TEST_AMQP_URL` and `TXRELAY_TEST_RABBITMQ_URL` for the management API with credentials for the default vhost |
| NATS Server 2.12 | `TXRELAY_TEST_NATS_URL` with JetStream enabled |

Database fixtures create and drop unique MySQL databases or PostgreSQL
schemas. Broker fixtures create and remove temporary topics, queues,
exchanges or streams.
