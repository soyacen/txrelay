module github.com/soyacen/txrelay/internal/integration

go 1.27.0

require (
	github.com/Azure/go-amqp v1.7.0
	github.com/IBM/sarama v1.62.0
	github.com/cloudevents/sdk-go/protocol/kafka_sarama/v2 v2.16.2
	github.com/cloudevents/sdk-go/v2 v2.16.2
	github.com/go-sql-driver/mysql v1.10.0
	github.com/jackc/pgx/v5 v5.13.0
	github.com/jmoiron/sqlx v1.4.0
	github.com/nats-io/nats.go v1.56.0
	github.com/redis/go-redis/v9 v9.24.1
	github.com/soyacen/txrelay v0.0.3
	github.com/soyacen/txrelay/persistence/mysql v0.0.0
	github.com/soyacen/txrelay/persistence/postgressql v0.0.0
	github.com/soyacen/txrelay/protocol/amqp v0.0.0
	github.com/soyacen/txrelay/protocol/kafka_sarama v0.0.0
	github.com/soyacen/txrelay/protocol/nats_jetstream v0.0.0
	github.com/soyacen/txrelay/protocol/redis_stream v0.0.0
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/cloudevents/sdk-go/protocol/nats_jetstream/v3 v3.0.0-20261202071423-f0a31399bf48 // indirect
	github.com/davecgh/go-spew v1.1.2-0.20180830191138-d8f796af33cc // indirect
	github.com/eapache/go-resiliency v1.7.0 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/hashicorp/go-uuid v1.0.4 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/jcmturner/aescts/v2 v2.0.0 // indirect
	github.com/jcmturner/dnsutils/v2 v2.0.0 // indirect
	github.com/jcmturner/gofork v1.7.6 // indirect
	github.com/jcmturner/gokrb5/v8 v8.4.4 // indirect
	github.com/jcmturner/rpc/v2 v2.0.3 // indirect
	github.com/json-iterator/go v1.1.12 // indirect
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/modern-go/concurrent v0.0.0-20180306012644-bacd9c7ef1dd // indirect
	github.com/modern-go/reflect2 v1.0.2 // indirect
	github.com/nats-io/nkeys v0.4.17 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
	github.com/rcrowley/go-metrics v0.0.0-20250401214520-65e299d6c5c9 // indirect
	github.com/soyacen/cloudevents_redis_streams v0.0.2 // indirect
	github.com/soyacen/gox v0.3.29 // indirect
	github.com/soyacen/txrelay/persistence v0.0.3 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/otel v1.47.0 // indirect
	go.opentelemetry.io/otel/log v1.47.0 // indirect
	go.opentelemetry.io/otel/metric v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.28.0 // indirect
	golang.org/x/crypto v0.59.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.44.0 // indirect
)

replace github.com/soyacen/txrelay => ../..

replace github.com/soyacen/txrelay/persistence/mysql => ../../persistence/mysql

replace github.com/soyacen/txrelay/persistence/postgressql => ../../persistence/postgressql

replace github.com/soyacen/txrelay/protocol/amqp => ../../protocol/amqp

replace github.com/soyacen/txrelay/protocol/kafka_sarama => ../../protocol/kafka_sarama

replace github.com/soyacen/txrelay/protocol/nats_jetstream => ../../protocol/nats_jetstream

replace github.com/soyacen/txrelay/protocol/redis_stream => ../../protocol/redis_stream

replace github.com/soyacen/txrelay/persistence => ../../persistence
