package kafka_sarama

import (
	"context"
	"fmt"
	"time"

	"github.com/IBM/sarama"
	"github.com/cloudevents/sdk-go/protocol/kafka_sarama/v2"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/soyacen/txrelay"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type Producer struct{ broker sarama.SyncProducer }

func NewProducer(settings Config) (*Producer, error) {
	config, err := NewConfig(settings.ClientID, settings)
	if err != nil {
		return nil, err
	}
	broker, err := sarama.NewSyncProducer(settings.Brokers, config)
	if err != nil {
		return nil, err
	}
	return &Producer{broker: broker}, nil
}

func (p *Producer) Close() error { return p.broker.Close() }

// Topic binds an outbox worker to a Kafka topic.
func (p *Producer) Topic(topic string) txrelay.HandleFunc {
	return func(ctx context.Context, delivery txrelay.Delivery) error {
		var timestamp time.Time
		if delivery.Event != nil {
			if v1, _ := delivery.Event.Context.(*cloudevents.EventContextV1); v1 != nil {
				timestamp = v1.GetTime()
			}
		}
		return p.Send(ctx, topic, delivery.Position.Key, delivery.Event, timestamp)
	}
}

// Send blocks until Sarama confirms delivery or returns a broker error.
func (p *Producer) Send(ctx context.Context, topic string, key []byte, event *cloudevents.Event, timestamp time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	payload, err := txrelay.MarshalEvent(event)
	if err != nil {
		return err
	}
	ctx, span := otel.Tracer("github.com/soyacen/txrelay/protocol/kafka_sarama").Start(ctx, "txrelay.outbox.publish")
	defer span.End()
	message := &sarama.ProducerMessage{Topic: topic, Key: sarama.ByteEncoder(key), Timestamp: timestamp}
	binding := kafka_sarama.NewMessage(payload, "application/cloudevents+json", nil)
	if err := kafka_sarama.WriteProducerMessage(kafka_sarama.WithSkipKeyMapping(ctx), binding, message); err != nil {
		return err
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	propagation.TraceContext{}.Inject(ctx, carrier)
	for key, value := range carrier {
		message.Headers = append(message.Headers, sarama.RecordHeader{Key: []byte(key), Value: []byte(value)})
	}
	if _, _, err := p.broker.SendMessage(message); err != nil {
		return fmt.Errorf("txrelay publish Kafka record: %w", err)
	}
	return nil
}
