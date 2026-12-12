// Package transfer builds the serialization transfer-encoding middlewares
// (compression + base64) from the declarative config, so the stores and buses
// apply them uniformly.
package transfer

import (
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/lz4"
)

// Lz4 is the compress value that selects LZ4 frame compression.
const Lz4 = lz4.Lz4

// SerializerMiddlewares returns the serializer middlewares for the configured
// compress ("lz4" or empty) and base64 flags, ordered so the resulting payload
// is base64(lz4(serialized)).
func SerializerMiddlewares(compress string, base64 bool) []serialization.SerializerMiddleware {
	var mw []serialization.SerializerMiddleware
	if compress == Lz4 {
		mw = append(mw, lz4.SerializerMiddleware())
	}
	if base64 {
		mw = append(mw, serialization.Base64SerializerMiddleware())
	}
	return mw
}

// DeserializerMiddlewares returns the deserializer middlewares for the
// configured compress and base64 flags.
func DeserializerMiddlewares(compress string, base64 bool) []serialization.DeserializerMiddleware {
	var mw []serialization.DeserializerMiddleware
	if compress == Lz4 {
		mw = append(mw, lz4.DeserializerMiddleware())
	}
	if base64 {
		mw = append(mw, serialization.Base64DeserializerMiddleware())
	}
	return mw
}

// CollectionSerializerMiddlewares returns the collection serializer middlewares
// for the configured compress and base64 flags.
func CollectionSerializerMiddlewares(compress string, base64 bool) []serialization.CollectionSerializerMiddleware {
	var mw []serialization.CollectionSerializerMiddleware
	if compress == Lz4 {
		mw = append(mw, lz4.CollectionSerializerMiddleware())
	}
	if base64 {
		mw = append(mw, serialization.Base64CollectionSerializerMiddleware())
	}
	return mw
}

// CollectionDeserializerMiddlewares returns the collection deserializer
// middlewares for the configured compress and base64 flags.
func CollectionDeserializerMiddlewares(compress string, base64 bool) []serialization.CollectionDeserializerMiddleware {
	var mw []serialization.CollectionDeserializerMiddleware
	if compress == Lz4 {
		mw = append(mw, lz4.CollectionDeserializerMiddleware())
	}
	if base64 {
		mw = append(mw, serialization.Base64CollectionDeserializerMiddleware())
	}
	return mw
}
