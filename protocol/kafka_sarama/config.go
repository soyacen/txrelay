// Package kafka_sarama builds the shared IBM Sarama client configuration and transports CloudEvents through Kafka.
package kafka_sarama

import (
	"crypto/tls"
	"fmt"
	"strings"
	"time"

	"github.com/IBM/sarama"
)

const (
	defaultClientID      = "txrelay"
	clientRequestTimeout = 30 * time.Second
)

// Config contains broker connection and authentication settings.
type Config struct {
	Brokers      []string
	Version      string
	ClientID     string
	SASLUsername string
	SASLPassword string
	TLS          *tls.Config
}

// NewConfig builds a Sarama configuration with the delivery guarantees required
// by the transactional outbox:
//
//   - acks=all and idempotent producer, so a broker acknowledgement means the
//     message was replicated according to min.insync.replicas;
//   - one in-flight request per connection, required by idempotence;
//   - consumer group offsets committed only after the durable receipt commits.
func NewConfig(clientID string, settings Config) (*sarama.Config, error) {
	cfg := sarama.NewConfig()

	version := strings.TrimSpace(settings.Version)
	if version == "" {
		version = "3.6.0"
	}
	parsedVersion, err := sarama.ParseKafkaVersion(version)
	if err != nil {
		return nil, fmt.Errorf("kafka: parse version %q: %w", settings.Version, err)
	}
	cfg.Version = parsedVersion

	cfg.ClientID = strings.TrimSpace(clientID)
	if cfg.ClientID == "" {
		cfg.ClientID = defaultClientID
	}

	cfg.Net.MaxOpenRequests = 1
	if settings.TLS != nil {
		cfg.Net.TLS.Enable = true
		cfg.Net.TLS.Config = settings.TLS.Clone()
	}
	cfg.Net.DialTimeout = 10 * time.Second
	cfg.Net.ReadTimeout = clientRequestTimeout
	cfg.Net.WriteTimeout = clientRequestTimeout
	if settings.SASLUsername != "" || settings.SASLPassword != "" {
		if strings.TrimSpace(settings.SASLUsername) == "" || settings.SASLPassword == "" {
			return nil, fmt.Errorf("kafka: SASL username and password must be set together")
		}
		cfg.Net.SASL.Enable = true
		cfg.Net.SASL.Mechanism = sarama.SASLTypePlaintext
		cfg.Net.SASL.User = settings.SASLUsername
		cfg.Net.SASL.Password = settings.SASLPassword
	}

	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Idempotent = true
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true
	cfg.Producer.Retry.Max = 5
	cfg.Producer.Retry.Backoff = 500 * time.Millisecond
	cfg.Producer.Timeout = clientRequestTimeout

	cfg.Consumer.Return.Errors = true
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	cfg.Consumer.Offsets.AutoCommit.Enable = true
	cfg.Consumer.Offsets.AutoCommit.Interval = time.Second
	cfg.Consumer.Group.Session.Timeout = 30 * time.Second
	cfg.Consumer.Group.Heartbeat.Interval = 3 * time.Second
	cfg.Consumer.Group.Rebalance.Timeout = 60 * time.Second

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("kafka: invalid configuration: %w", err)
	}
	return cfg, nil
}
