# CloudEvents AMQP binding

The binding files come from CloudEvents Go SDK's
`protocol/amqp/v2.16.2` tag under `protocol/amqp/v2` and are licensed under
Apache-2.0. This local replacement contains the binding's wire encoder and
decoder. The adapter uses go-amqp v1 for link management and settlement.
The settlement helper uses go-amqp v1's `ErrCond` type.
