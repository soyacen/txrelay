// Package cewire decodes broker messages before durable receipt classification.
package cewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"unicode/utf8"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/binding/format"
	"github.com/cloudevents/sdk-go/v2/binding/spec"
	"github.com/cloudevents/sdk-go/v2/types"
)

type brokerMessage interface {
	binding.MessageReader
	binding.MessageMetadataReader
}

// Decode returns nil for malformed records. The receiver persists an invalid
// receipt before the adapter acknowledges such a record.
func Decode(ctx context.Context, message brokerMessage) *cloudevents.Event {
	if message.ReadEncoding() == binding.EncodingStructured {
		var writer structuredWriter
		if err := message.ReadStructured(ctx, &writer); err != nil {
			return nil
		}
		return writer.event
	}
	if message.ReadEncoding() == binding.EncodingBinary {
		message = binaryReader{message}
	}
	event, err := binding.ToEvent(ctx, message)
	if err != nil {
		return nil
	}
	return event
}

// Some bindings iterate over a map of headers. Conflicting attributes
// must not let map iteration order decide the identity or content type.
type binaryReader struct{ brokerMessage }

func (m binaryReader) ReadBinary(ctx context.Context, w binding.BinaryWriter) error {
	return m.brokerMessage.ReadBinary(ctx, &binaryWriter{BinaryWriter: w, seen: make(map[string]any)})
}

type binaryWriter struct {
	binding.BinaryWriter
	seen map[string]any
}

var errDuplicate = errors.New("txrelay: conflicting CloudEvent attributes")

func (w *binaryWriter) SetAttribute(attr spec.Attribute, value any) error {
	name := attr.Name()
	if previous, ok := w.seen[name]; ok {
		if attr.Kind() == spec.DataContentType {
			a, errA := types.Format(previous)
			b, errB := types.Format(value)
			if errA == nil && errB == nil && strings.TrimSpace(a) == strings.TrimSpace(b) {
				return nil
			}
		}
		return errDuplicate
	}
	w.seen[name] = value
	return w.BinaryWriter.SetAttribute(attr, value)
}

func (w *binaryWriter) SetExtension(name string, value any) error {
	name = strings.ToLower(name)
	if _, ok := w.seen[name]; ok {
		return errDuplicate
	}
	w.seen[name] = value
	return w.BinaryWriter.SetExtension(name, value)
}

type structuredWriter struct{ event *cloudevents.Event }

func (w *structuredWriter) SetStructuredEvent(_ context.Context, f format.Format, r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if f.MediaType() == format.JSON.MediaType() {
		w.event = DecodeJSON(data)
		return nil
	}
	w.event = new(cloudevents.Event)
	return f.Unmarshal(data, w.event)
}

// DecodeJSON reads attributes separately so the SDK cannot interpret JSON strings
// as plain text for mixed-case and vendor JSON media types.
func DecodeJSON(data []byte) *cloudevents.Event {
	if !utf8.Valid(data) {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return nil
	}
	fields := make(map[string]json.RawMessage)
	for dec.More() {
		token, err := dec.Token()
		name, ok := token.(string)
		if err != nil || !ok || name == "" || fields[name] != nil || name != strings.ToLower(name) {
			return nil
		}
		var value json.RawMessage
		if dec.Decode(&value) != nil {
			return nil
		}
		fields[name] = value
	}
	if token, err := dec.Token(); err != nil || token != json.Delim('}') {
		return nil
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil
	}
	var version string
	if json.Unmarshal(fields["specversion"], &version) != nil || version != cloudevents.VersionV1 {
		return nil
	}
	raw, encoded := fields["data"], fields["data_base64"]
	delete(fields, "data")
	delete(fields, "data_base64")
	attrs, err := json.Marshal(fields)
	var event cloudevents.Event
	if err != nil || json.Unmarshal(attrs, &event) != nil {
		return nil
	}
	switch {
	case encoded != nil:
		if raw != nil || encoded[0] != '"' || json.Unmarshal(encoded, &event.DataEncoded) != nil {
			return nil
		}
		event.DataBase64 = true
	case raw != nil:
		media := strings.ToLower(strings.TrimSpace(event.DataMediaType()))
		if media == "" || media == "application/json" || media == "text/json" || strings.HasSuffix(media, "+json") {
			event.DataEncoded = raw
		} else {
			var text string
			if raw[0] != '"' || json.Unmarshal(raw, &text) != nil {
				return nil
			}
			event.DataEncoded = []byte(text)
		}
	}
	return &event
}
