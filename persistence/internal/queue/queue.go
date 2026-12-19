// Package queue holds queue rules shared by the SQL adapters.
package queue

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/soyacen/txrelay"
)

const (
	Pending = 1
	Leased  = 2
	Done    = 3
	Dead    = 4
	Skipped = 5
)

func ValidateConsumer(consumer string) error {
	if strings.TrimSpace(consumer) == "" || len(consumer) > 128 {
		return errors.New("txrelay: invalid consumer name")
	}
	return nil
}

func EncodeEvent(event *cloudevents.Event, key []byte) ([]byte, error) {
	if len(key) == 0 || len(key) > 512 {
		return nil, errors.New("txrelay: outbox ordering key must contain 1 to 512 bytes")
	}
	return txrelay.MarshalEvent(event)
}

type Receipt struct {
	Source, ID, Reason *string
	Payload, Trace     []byte
	StreamKey          []byte
	Status             int
}

func PrepareReceipt(inbox bool, receipt txrelay.Receipt) (Receipt, error) {
	position := receipt.Position
	if !inbox || strings.TrimSpace(position.Protocol) == "" || len(position.Protocol) > 32 ||
		strings.TrimSpace(position.Destination) == "" || len(position.Destination) > 1024 || position.Partition < 0 {
		return Receipt{}, errors.New("txrelay: invalid inbox or broker position")
	}
	row := Receipt{Status: Pending}
	if len(position.Key) != 0 {
		digest := sha256.Sum256(position.Key)
		row.StreamKey = digest[:]
	}
	switch receipt.Disposition {
	case txrelay.Accepted, txrelay.Ignored:
		payload, err := txrelay.MarshalEvent(receipt.Event)
		if err != nil {
			return Receipt{}, err
		}
		source, id := receipt.Event.Source(), receipt.Event.ID()
		row.Source, row.ID, row.Payload = &source, &id, payload
		if receipt.Disposition == txrelay.Ignored {
			reason := "unregistered_event_type"
			row.Status, row.Reason = Skipped, &reason
		}
	case txrelay.Invalid:
		reason := "invalid_cloud_event"
		row.Status, row.Reason = Dead, &reason
	default:
		return Receipt{}, errors.New("txrelay: invalid receipt disposition")
	}
	if len(position.Trace) > 0 {
		var err error
		row.Trace, err = json.Marshal(position.Trace)
		if err != nil {
			return Receipt{}, err
		}
	}
	return row, nil
}

// BatchToken is the random prefix shared by one bulk lease update. Both
// adapters append the row ID in SQL to fence each delivery independently.
func BatchToken() string {
	var prefix [16]byte
	rand.Read(prefix[:])
	return fmt.Sprintf("%x:", prefix)
}

func DecodeDelivery(id uint64, attempts int, position txrelay.Position, payload []byte, prefix string) (txrelay.Delivery, error) {
	event := new(cloudevents.Event)
	if err := json.Unmarshal(payload, event); err != nil {
		return txrelay.Delivery{}, fmt.Errorf("decode stored CloudEvent: %w", err)
	}
	return txrelay.Delivery{ID: id, Attempts: attempts, Position: position, Event: event, Token: fmt.Sprintf("%s%d", prefix, id)}, nil
}

func DecodeDeadLetter(id uint64, attempts int, position txrelay.Position, payload []byte, reason string) (txrelay.DeadLetter, error) {
	letter := txrelay.DeadLetter{ID: id, Attempts: attempts, Position: position, Reason: reason}
	if len(payload) > 0 {
		var envelope struct {
			Source string `json:"source"`
			ID     string `json:"id"`
			Type   string `json:"type"`
		}
		if err := json.Unmarshal(payload, &envelope); err != nil {
			return txrelay.DeadLetter{}, fmt.Errorf("read dead letter %d identity: %w", id, err)
		}
		letter.EventSource, letter.EventID, letter.EventType = envelope.Source, envelope.ID, envelope.Type
		letter.Replayable = true
	}
	return letter, nil
}
