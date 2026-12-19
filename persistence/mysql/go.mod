module github.com/soyacen/txrelay/persistence/mysql

go 1.27.0

require (
	github.com/DATA-DOG/go-sqlmock v1.5.2
	github.com/cloudevents/sdk-go/v2 v2.16.2
	github.com/jmoiron/sqlx v1.4.0
	github.com/soyacen/gox v0.3.29
	github.com/soyacen/txrelay v0.0.3
	github.com/soyacen/txrelay/persistence v0.0.3
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/go-sql-driver/mysql v1.10.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/json-iterator/go v1.1.12 // indirect
	github.com/modern-go/concurrent v0.0.0-20180306012644-bacd9c7ef1dd // indirect
	github.com/modern-go/reflect2 v1.0.2 // indirect
	go.opentelemetry.io/otel v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.28.0 // indirect
)

replace github.com/soyacen/txrelay => ../..

replace github.com/soyacen/txrelay/persistence => ..
