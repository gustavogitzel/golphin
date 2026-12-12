package serialization

import (
	"context"
	"encoding/base64"
)

func base64Encode(b []byte) ([]byte, error) {
	return []byte(base64.StdEncoding.EncodeToString(b)), nil
}

func base64Decode(b []byte) ([]byte, error) {
	return base64.StdEncoding.DecodeString(string(b))
}

// Base64SerializerMiddleware applies base64 transfer encoding after
// serialization.
func Base64SerializerMiddleware() SerializerMiddleware {
	return func(next SerializeFunc) SerializeFunc {
		return func(ctx context.Context, v any) (SerializedData, error) {
			data, err := next(ctx, v)
			if err != nil {
				return SerializedData{}, err
			}
			return data.AddTransferEncoding(Base64, base64Encode)
		}
	}
}

// Base64DeserializerMiddleware removes base64 transfer encoding before
// deserialization.
func Base64DeserializerMiddleware() DeserializerMiddleware {
	return func(next DeserializeFunc) DeserializeFunc {
		return func(ctx context.Context, data SerializedData, target any) error {
			decoded, err := data.RemoveTransferEncoding(Base64, base64Decode)
			if err != nil {
				return err
			}
			return next(ctx, decoded, target)
		}
	}
}

// Base64CollectionSerializerMiddleware applies base64 transfer encoding after
// collection serialization.
func Base64CollectionSerializerMiddleware() CollectionSerializerMiddleware {
	return func(next CollectionSerializeFunc) CollectionSerializeFunc {
		return func(ctx context.Context, values any) (SerializedData, error) {
			data, err := next(ctx, values)
			if err != nil {
				return SerializedData{}, err
			}
			return data.AddTransferEncoding(Base64, base64Encode)
		}
	}
}

// Base64CollectionDeserializerMiddleware removes base64 transfer encoding
// before collection deserialization.
func Base64CollectionDeserializerMiddleware() CollectionDeserializerMiddleware {
	return func(next CollectionDeserializeFunc) CollectionDeserializeFunc {
		return func(ctx context.Context, data SerializedData, target any) error {
			decoded, err := data.RemoveTransferEncoding(Base64, base64Decode)
			if err != nil {
				return err
			}
			return next(ctx, decoded, target)
		}
	}
}
