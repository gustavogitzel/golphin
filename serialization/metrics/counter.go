package metrics

import (
	"context"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
)

const (
	serializerTotalCounter        = "golphin.serialization.serializer.total.counter"
	serializerSuccessfulCounter   = "golphin.serialization.serializer.successful.counter"
	serializerFailedCounter       = "golphin.serialization.serializer.failed.counter"
	deserializerTotalCounter      = "golphin.serialization.deserializer.total.counter"
	deserializerSuccessfulCounter = "golphin.serialization.deserializer.successful.counter"
	deserializerFailedCounter     = "golphin.serialization.deserializer.failed.counter"
)

// CountingSerializerMiddleware counts total, successful and failed
// serializations.
func CountingSerializerMiddleware(meter metrics.Meter) serialization.SerializerMiddleware {
	return func(next serialization.SerializeFunc) serialization.SerializeFunc {
		return func(ctx context.Context, v any) (serialization.SerializedData, error) {
			data, err := next(ctx, v)
			labels := serializerLabels(v, data)

			meter.Counter(serializerTotalCounter, "Total serialized objects counter", labels).Inc()
			if err != nil {
				meter.Counter(serializerFailedCounter, "Failed serialized objects counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(serializerSuccessfulCounter, "Successful serialized objects counter", labels).Inc()
			}
			return data, err
		}
	}
}

// CountingDeserializerMiddleware counts total, successful and failed
// deserializations.
func CountingDeserializerMiddleware(meter metrics.Meter) serialization.DeserializerMiddleware {
	return func(next serialization.DeserializeFunc) serialization.DeserializeFunc {
		return func(ctx context.Context, data serialization.SerializedData, target any) error {
			err := next(ctx, data, target)
			labels := deserializerLabels(data, target)

			meter.Counter(deserializerTotalCounter, "Total deserialized objects counter", labels).Inc()
			if err != nil {
				meter.Counter(deserializerFailedCounter, "Failed deserialized objects counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(deserializerSuccessfulCounter, "Successful deserialized objects counter", labels).Inc()
			}
			return err
		}
	}
}

// CountingCollectionSerializerMiddleware counts total, successful and failed
// collection serializations.
func CountingCollectionSerializerMiddleware(meter metrics.Meter) serialization.CollectionSerializerMiddleware {
	return func(next serialization.CollectionSerializeFunc) serialization.CollectionSerializeFunc {
		return func(ctx context.Context, values any) (serialization.SerializedData, error) {
			data, err := next(ctx, values)
			labels := serializerLabels(values, data)

			meter.Counter(serializerTotalCounter, "Total serialized objects counter", labels).Inc()
			if err != nil {
				meter.Counter(serializerFailedCounter, "Failed serialized objects counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(serializerSuccessfulCounter, "Successful serialized objects counter", labels).Inc()
			}
			return data, err
		}
	}
}

// CountingCollectionDeserializerMiddleware counts total, successful and failed
// collection deserializations.
func CountingCollectionDeserializerMiddleware(meter metrics.Meter) serialization.CollectionDeserializerMiddleware {
	return func(next serialization.CollectionDeserializeFunc) serialization.CollectionDeserializeFunc {
		return func(ctx context.Context, data serialization.SerializedData, target any) error {
			err := next(ctx, data, target)
			labels := deserializerLabels(data, target)

			meter.Counter(deserializerTotalCounter, "Total deserialized objects counter", labels).Inc()
			if err != nil {
				meter.Counter(deserializerFailedCounter, "Failed deserialized objects counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(deserializerSuccessfulCounter, "Successful deserialized objects counter", labels).Inc()
			}
			return err
		}
	}
}
