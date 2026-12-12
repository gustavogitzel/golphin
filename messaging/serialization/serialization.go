// Package serialization bridges the messaging core with the serialization core:
// it turns SerializedData into a Message (adding schema metadata headers) and
// reads it back.
package serialization

import (
	"fmt"
	"strings"
	"time"

	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/serialization"
)

// Schema metadata header names.
const (
	SchemaEncodingHeader          = "X-Golphin-Schema-Encoding"
	SchemaProviderHeader          = "X-Golphin-Schema-Provider"
	SchemaTypeHeader              = "X-Golphin-Schema-Type"
	SchemaVersionHeader           = "X-Golphin-Schema-Version"
	SchemaDefinitionHeader        = "X-Golphin-Schema-Definition"
	SchemaCompatibilityModeHeader = "X-Golphin-Schema-Compatibility-Mode"
	SchemaTransferEncodingHeader  = "X-Golphin-Schema-Transfer-Encoding"
)

// SerializedMessage builds a Message from a reference, serialized data, extra
// headers and a timestamp, adding the schema metadata headers. The schema
// headers win on name conflicts with the provided headers.
func SerializedMessage(
	ref messaging.MessageReference,
	data serialization.SerializedData,
	headers messaging.MessageHeaders,
	timestamp time.Time,
) messaging.Message {
	schemaHeaders := []messaging.MessageHeader{
		{Name: SchemaEncodingHeader, Value: string(data.Encoding)},
		{Name: SchemaProviderHeader, Value: string(data.Provider)},
	}
	if data.SchemaCompatibilityMode != "" {
		schemaHeaders = append(schemaHeaders, messaging.MessageHeader{Name: SchemaCompatibilityModeHeader, Value: string(data.SchemaCompatibilityMode)})
	}
	if data.SchemaType != "" {
		schemaHeaders = append(schemaHeaders, messaging.MessageHeader{Name: SchemaTypeHeader, Value: string(data.SchemaType)})
	}
	if data.SchemaVersion != "" {
		schemaHeaders = append(schemaHeaders, messaging.MessageHeader{Name: SchemaVersionHeader, Value: string(data.SchemaVersion)})
	}
	if data.SchemaDefinition != "" {
		schemaHeaders = append(schemaHeaders, messaging.MessageHeader{Name: SchemaDefinitionHeader, Value: string(data.SchemaDefinition)})
	}
	if len(data.TransferEncoding) > 0 {
		schemaHeaders = append(schemaHeaders, messaging.MessageHeader{Name: SchemaTransferEncodingHeader, Value: strings.Join(data.TransferEncoding, ",")})
	}

	return messaging.Message{
		Ref:       ref,
		Payload:   data.Data,
		Headers:   headers.Merge(messaging.NewMessageHeaders(schemaHeaders...)),
		Timestamp: timestamp,
	}
}

// SerializedDataOf reads the SerializedData of a message, reporting false when
// the encoding or provider header is absent.
func SerializedDataOf(m messaging.Message) (serialization.SerializedData, bool) {
	encoding, ok := encodingOf(m)
	if !ok {
		return serialization.SerializedData{}, false
	}
	provider, ok := providerOf(m)
	if !ok {
		return serialization.SerializedData{}, false
	}
	return serializedData(m, encoding, provider), true
}

// RequiredSerializedData reads the SerializedData of a message, failing when
// the encoding or provider header is absent.
func RequiredSerializedData(m messaging.Message) (serialization.SerializedData, error) {
	encoding, ok := encodingOf(m)
	if !ok {
		return serialization.SerializedData{}, fmt.Errorf(
			"serialization encoding not specified. The message must contain the header '%s'",
			SchemaEncodingHeader,
		)
	}
	provider, ok := providerOf(m)
	if !ok {
		return serialization.SerializedData{}, fmt.Errorf(
			"serialization provider not specified. The message must contain the header '%s'",
			SchemaProviderHeader,
		)
	}
	return serializedData(m, encoding, provider), nil
}

func encodingOf(m messaging.Message) (serialization.Encoding, bool) {
	value, ok := headerValue(m, SchemaEncodingHeader)
	if !ok || value == "" {
		return "", false
	}
	return serialization.Encoding(value), true
}

func providerOf(m messaging.Message) (serialization.Provider, bool) {
	value, ok := headerValue(m, SchemaProviderHeader)
	if !ok || value == "" {
		return "", false
	}
	return serialization.Provider(value), true
}

func serializedData(m messaging.Message, encoding serialization.Encoding, provider serialization.Provider) serialization.SerializedData {
	return serialization.SerializedData{
		Data:                    m.Payload,
		Encoding:                encoding,
		Provider:                provider,
		SchemaType:              serialization.SchemaType(headerOrEmpty(m, SchemaTypeHeader)),
		SchemaVersion:           serialization.SchemaVersion(headerOrEmpty(m, SchemaVersionHeader)),
		SchemaDefinition:        serialization.SchemaDefinition(headerOrEmpty(m, SchemaDefinitionHeader)),
		SchemaCompatibilityMode: serialization.SchemaCompatibilityMode(headerOrEmpty(m, SchemaCompatibilityModeHeader)),
		TransferEncoding:        splitTransferEncoding(headerOrEmpty(m, SchemaTransferEncodingHeader)),
	}
}

func headerValue(m messaging.Message, name string) (string, bool) {
	header, ok := m.Headers.Get(name)
	if !ok {
		return "", false
	}
	return header.Value, true
}

func headerOrEmpty(m messaging.Message, name string) string {
	value, _ := headerValue(m, name)
	return value
}

func splitTransferEncoding(value string) []string {
	if value == "" {
		return nil
	}
	return strings.Split(value, ",")
}
