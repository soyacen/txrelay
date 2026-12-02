package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	wire "github.com/Azure/go-amqp"
	"github.com/soyacen/txrelay"
	relayamqp "github.com/soyacen/txrelay/protocol/amqp"
)

func TestAMQPAcknowledgementGaps(t *testing.T) {
	endpoint, management := os.Getenv("TXRELAY_TEST_AMQP_URL"), os.Getenv("TXRELAY_TEST_RABBITMQ_URL")
	if endpoint == "" || management == "" {
		t.Skip("set TXRELAY_TEST_AMQP_URL and TXRELAY_TEST_RABBITMQ_URL for disposable RabbitMQ integration tests")
	}
	for _, db := range []struct {
		name  string
		setup func(*testing.T) Fixture
	}{{"MySQL", mysqlFixture}, {"PostgreSQL", postgresFixture}} {
		t.Run(db.name, func(t *testing.T) {
			f := db.setup(t)
			name := "txrelay-" + strings.ToLower(rand.Text())
			createRabbitEntity(t, management, "/api/queues/%2F/"+name, `{"durable":true}`)
			createRabbitEntity(t, management, "/api/exchanges/%2F/"+name, `{"type":"direct","durable":true}`)

			queueAddress := "/queues/" + name
			producer, err := relayamqp.NewProducer(relayamqp.Config{URL: endpoint, Address: queueAddress})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = producer.Close() })
			unroutable, err := relayamqp.NewProducer(relayamqp.Config{URL: endpoint, Address: "/exchanges/" + name + "/missing"})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = unroutable.Close() })
			checkBrokerAcknowledgementGaps(t, f, brokerPipeline{
				publish: producer.Outbox(), reject: unroutable.Outbox(),
				start: func(receiver txrelay.Receiver) (func(context.Context) error, error) {
					consumer, err := relayamqp.NewConsumer(relayamqp.Config{URL: endpoint, Address: queueAddress}, receiver)
					if err != nil {
						return nil, err
					}
					return consumer.Run, nil
				},
				invalid: func(ctx context.Context) error { return sendInvalidAMQP(ctx, endpoint, queueAddress) },
			})
		})
	}
}

func createRabbitEntity(t *testing.T, endpoint, path, definition string) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	mutate := func(ctx context.Context, method, body string) error {
		req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(endpoint, "/")+path, strings.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("RabbitMQ management %s %s: %s", method, path, resp.Status)
		}
		return nil
	}
	if err := mutate(t.Context(), http.MethodPut, definition); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mutate(context.WithoutCancel(t.Context()), http.MethodDelete, ""); err != nil {
			t.Error(err)
		}
	})
}

func sendInvalidAMQP(ctx context.Context, endpoint, address string) error {
	conn, err := wire.Dial(ctx, endpoint, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	session, err := conn.NewSession(ctx, nil)
	if err != nil {
		return err
	}
	sender, err := session.NewSender(ctx, address, &wire.SenderOptions{SettlementMode: wire.SenderSettleModeUnsettled.Ptr()})
	if err != nil {
		return err
	}
	receipt, err := sender.SendWithReceipt(ctx, wire.NewMessage([]byte("invalid event")), nil)
	if err != nil {
		return err
	}
	state, err := receipt.Wait(ctx)
	if err != nil {
		return err
	}
	if _, ok := state.(*wire.StateAccepted); !ok {
		return errors.New("broker did not accept malformed test message")
	}
	return nil
}
