package queue

import (
	"bytes"
	"testing"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/soyacen/txrelay"
)

func TestPrepareReceiptClassification(t *testing.T) {
	event := cloudevents.NewEvent()
	event.SetSource("/orders")
	event.SetID("not-a-uuid")
	event.SetType("orders.paid")
	position := txrelay.Position{Protocol: "kafka", Destination: "orders", Partition: 1, Sequence: new(uint64(42)), Trace: map[string]string{"traceparent": "test"}}

	for _, test := range []struct {
		disposition txrelay.Disposition
		status      int
		reason      string
		validEvent  bool
	}{
		{txrelay.Accepted, Pending, "", true},
		{txrelay.Ignored, Skipped, "unregistered_event_type", true},
		{txrelay.Invalid, Dead, "invalid_cloud_event", false},
	} {
		row, err := PrepareReceipt(true, txrelay.Receipt{Position: position, Disposition: test.disposition, Event: &event})
		if err != nil {
			t.Fatal(err)
		}
		var reason string
		if row.Reason != nil {
			reason = *row.Reason
		}
		if row.Status != test.status || reason != test.reason || string(row.Trace) != `{"traceparent":"test"}` {
			t.Fatalf("disposition %v: unexpected row %+v", test.disposition, row)
		}
		if test.validEvent {
			if row.ID == nil || *row.ID != event.ID() || row.Source == nil || *row.Source != event.Source() || len(row.Payload) == 0 {
				t.Fatalf("lost envelope identity: %+v", row)
			}
		} else if row.ID != nil || row.Source != nil || row.Payload != nil {
			t.Fatalf("invalid envelope identity persisted: %+v", row)
		}
	}
}

func TestPrepareReceiptGroupsOnlyKeyedRecords(t *testing.T) {
	position := txrelay.Position{Protocol: "amqp", Destination: "/queues/orders"}
	for _, key := range [][]byte{nil, {}, {1, 0, 255}} {
		position.Key = key
		receipt := txrelay.Receipt{Position: position, Disposition: txrelay.Invalid}
		row, err := PrepareReceipt(true, receipt)
		if err != nil || (len(key) != 0) != (len(row.StreamKey) == 32) {
			t.Fatalf("key %x produced digest %x and error %v", key, row.StreamKey, err)
		}
		receipt.Position.Sequence = new(uint64(42))
		other, err := PrepareReceipt(true, receipt)
		if err != nil || !bytes.Equal(row.StreamKey, other.StreamKey) {
			t.Fatalf("broker sequence changed digest %x to %x (%v)", row.StreamKey, other.StreamKey, err)
		}
	}
}
