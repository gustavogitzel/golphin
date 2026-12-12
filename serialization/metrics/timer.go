package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
)

const (
	serializerTotalTimer   = "golphin.serialization.serializer.total.timer"
	deserializerTotalTimer = "golphin.serialization.deserializer.total.timer"
)

// TimingSerializerMiddleware records the serialization duration.
func TimingSerializerMiddleware(meter metrics.Meter) serialization.SerializerMiddleware {
	return func(next serialization.SerializeFunc) serialization.SerializeFunc {
		return func(ctx context.Context, v any) (serialization.SerializedData, error) {
			start := time.Now()
			data, err := next(ctx, v)
			meter.Timer(serializerTotalTimer, "Total serialized objects timer", serializerLabels(v, data)).
				Record(time.Since(start))
			return data, err
		}
	}
}

// TimingDeserializerMiddleware records the deserialization duration.
func TimingDeserializerMiddleware(meter metrics.Meter) serialization.DeserializerMiddleware {
	return func(next serialization.DeserializeFunc) serialization.DeserializeFunc {
		return func(ctx context.Context, data serialization.SerializedData, target any) error {
			start := time.Now()
			err := next(ctx, data, target)
			meter.Timer(deserializerTotalTimer, "Total deserialized objects timer", deserializerLabels(data, target)).
				Record(time.Since(start))
			return err
		}
	}
}

// TimingCollectionSerializerMiddleware records the collection serialization
// duration.
func TimingCollectionSerializerMiddleware(meter metrics.Meter) serialization.CollectionSerializerMiddleware {
	return func(next serialization.CollectionSerializeFunc) serialization.CollectionSerializeFunc {
		return func(ctx context.Context, values any) (serialization.SerializedData, error) {
			start := time.Now()
			data, err := next(ctx, values)
			meter.Timer(serializerTotalTimer, "Total serialized objects timer", serializerLabels(values, data)).
				Record(time.Since(start))
			return data, err
		}
	}
}

// TimingCollectionDeserializerMiddleware records the collection deserialization
// duration.
func TimingCollectionDeserializerMiddleware(meter metrics.Meter) serialization.CollectionDeserializerMiddleware {
	return func(next serialization.CollectionDeserializeFunc) serialization.CollectionDeserializeFunc {
		return func(ctx context.Context, data serialization.SerializedData, target any) error {
			start := time.Now()
			err := next(ctx, data, target)
			meter.Timer(deserializerTotalTimer, "Total deserialized objects timer", deserializerLabels(data, target)).
				Record(time.Since(start))
			return err
		}
	}
}
