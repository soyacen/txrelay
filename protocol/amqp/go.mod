module github.com/soyacen/txrelay/protocol/amqp

go 1.27.0

require (
	github.com/Azure/go-amqp v1.7.0
	github.com/cloudevents/sdk-go/protocol/amqp/v2 v2.16.2
	github.com/cloudevents/sdk-go/v2 v2.16.2
	github.com/soyacen/txrelay v0.0.0
	go.opentelemetry.io/otel v1.47.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/json-iterator/go v1.1.12 // indirect
	github.com/modern-go/concurrent v0.0.0-20180306012644-bacd9c7ef1dd // indirect
	github.com/modern-go/reflect2 v1.0.2 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/otel/log v1.47.0 // indirect
	go.opentelemetry.io/otel/metric v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.28.0 // indirect
)

replace github.com/soyacen/txrelay => ../..

replace github.com/cloudevents/sdk-go/protocol/amqp/v2 => ./third_party/cloudevents-amqp
