package lz4

import (
	"bytes"
	"context"
	"io"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/pierrec/lz4/v4"
)

// Lz4 is the transfer encoding name for LZ4 frame compression.
const Lz4 = "lz4"

func compress(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	w := lz4.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decompress(data []byte) ([]byte, error) {
	r := lz4.NewReader(bytes.NewReader(data))
	return io.ReadAll(r)
}

// SerializerMiddleware applies LZ4 compression after serialization.
func SerializerMiddleware() serialization.SerializerMiddleware {
	return func(next serialization.SerializeFunc) serialization.SerializeFunc {
		return func(ctx context.Context, v any) (serialization.SerializedData, error) {
			data, err := next(ctx, v)
			if err != nil {
				return serialization.SerializedData{}, err
			}
			return data.AddTransferEncoding(Lz4, compress)
		}
	}
}

// DeserializerMiddleware removes LZ4 compression before deserialization.
func DeserializerMiddleware() serialization.DeserializerMiddleware {
	return func(next serialization.DeserializeFunc) serialization.DeserializeFunc {
		return func(ctx context.Context, data serialization.SerializedData, target any) error {
			decoded, err := data.RemoveTransferEncoding(Lz4, decompress)
			if err != nil {
				return err
			}
			return next(ctx, decoded, target)
		}
	}
}

// CollectionSerializerMiddleware applies LZ4 compression after collection
// serialization.
func CollectionSerializerMiddleware() serialization.CollectionSerializerMiddleware {
	return func(next serialization.CollectionSerializeFunc) serialization.CollectionSerializeFunc {
		return func(ctx context.Context, values any) (serialization.SerializedData, error) {
			data, err := next(ctx, values)
			if err != nil {
				return serialization.SerializedData{}, err
			}
			return data.AddTransferEncoding(Lz4, compress)
		}
	}
}

// CollectionDeserializerMiddleware removes LZ4 compression before collection
// deserialization.
func CollectionDeserializerMiddleware() serialization.CollectionDeserializerMiddleware {
	return func(next serialization.CollectionDeserializeFunc) serialization.CollectionDeserializeFunc {
		return func(ctx context.Context, data serialization.SerializedData, target any) error {
			decoded, err := data.RemoveTransferEncoding(Lz4, decompress)
			if err != nil {
				return err
			}
			return next(ctx, decoded, target)
		}
	}
}
