package kafka_sarama

import (
	"testing"

	"github.com/IBM/sarama"
)

func TestNewConfigUsesDeliveryGuarantees(t *testing.T) {
	cfg, err := NewConfig("client", Config{Version: "3.6.0"})
	if err != nil {
		t.Fatalf("NewConfig: %v", err)
	}
	if cfg.ClientID != "client" {
		t.Fatalf("client id = %q", cfg.ClientID)
	}
	if cfg.Version != sarama.V3_6_0_0 {
		t.Fatalf("version = %v", cfg.Version)
	}
	if cfg.Producer.RequiredAcks != sarama.WaitForAll {
		t.Fatalf("required acks = %v", cfg.Producer.RequiredAcks)
	}
	if !cfg.Producer.Idempotent {
		t.Fatal("producer must enable idempotence")
	}
	if cfg.Net.MaxOpenRequests != 1 {
		t.Fatalf("max open requests = %d", cfg.Net.MaxOpenRequests)
	}
	if cfg.Consumer.Offsets.Initial != sarama.OffsetOldest {
		t.Fatalf("initial offset = %v", cfg.Consumer.Offsets.Initial)
	}
	if !cfg.Consumer.Offsets.AutoCommit.Enable {
		t.Fatal("consumer auto commit must stay enabled so MarkMessage eventually commits")
	}
	if cfg.Net.SASL.Enable {
		t.Fatal("SASL must remain disabled when no credentials are configured")
	}
}

func TestNewConfigFallsBackToDefaultClientID(t *testing.T) {
	cfg, err := NewConfig("  ", Config{Version: "3.6.0"})
	if err != nil {
		t.Fatalf("NewConfig: %v", err)
	}
	if cfg.ClientID != defaultClientID {
		t.Fatalf("client id = %q, want %q", cfg.ClientID, defaultClientID)
	}
}

func TestNewConfigRejectsInvalidVersion(t *testing.T) {
	if _, err := NewConfig("client", Config{Version: "not-a-version"}); err == nil {
		t.Fatal("expected an invalid version error")
	}
}

func TestNewConfigEnablesSASLPlain(t *testing.T) {
	settings := Config{Version: "3.6.0", SASLUsername: "client", SASLPassword: " test-password "}
	cfg, err := NewConfig("client", settings)
	if err != nil {
		t.Fatalf("NewConfig: %v", err)
	}
	if !cfg.Net.SASL.Enable || !cfg.Net.SASL.Handshake || cfg.Net.SASL.Mechanism != sarama.SASLTypePlaintext {
		t.Fatal("expected SASL/PLAIN with a handshake")
	}
	if cfg.Net.SASL.User != settings.SASLUsername || cfg.Net.SASL.Password != settings.SASLPassword {
		t.Fatal("SASL credentials were not passed through verbatim")
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestNewConfigRejectsIncompleteSASLCredentials(t *testing.T) {
	for _, settings := range []Config{
		{Version: "3.6.0", SASLUsername: "client"},
		{Version: "3.6.0", SASLPassword: "test-password"},
		{Version: "3.6.0", SASLUsername: " ", SASLPassword: "test-password"},
	} {
		if _, err := NewConfig("client", settings); err == nil {
			t.Fatal("expected incomplete SASL credentials to fail")
		}
	}
}

func TestNewConfigRequiresIdempotentVersion(t *testing.T) {
	if _, err := NewConfig("orders", Config{Version: "0.10.2.0"}); err == nil {
		t.Fatal("accepted Kafka version without idempotent producers")
	}
}
