// Package autoconfigure resolves value serializers/deserializers from config,
// selecting the provider (Avro binary or Jackson JSON) from the registered
// providers. It is shared by the bus auto-configurations so a single application
// can publish Avro events and Jackson commands.
package autoconfigure

import (
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
	serializationmetrics "github.com/gustavogitzel/golphin/serialization/metrics"
	"github.com/gustavogitzel/golphin/serialization/transfer"
)

// ResolveSerializer builds a value serializer for the given serialization
// config, resolving the provider and wrapping it with the transfer (compress +
// base64) and metrics middlewares.
func ResolveSerializer(providers serialization.Providers, cfg config.SerializationConfig, meter metrics.Meter) (serialization.Serializer, error) {
	encoding, err := serialization.ParseEncoding(cfg.Encoding)
	if err != nil {
		return nil, err
	}
	provider, err := serialization.ParseProvider(cfg.Provider)
	if err != nil {
		return nil, err
	}
	sp, err := providers.SerializerFor(encoding, provider)
	if err != nil {
		return nil, err
	}
	return serialization.NewSerializer(
		sp,
		append(
			transfer.SerializerMiddlewares(cfg.Compress, cfg.Base64),
			serializationmetrics.TimingSerializerMiddleware(meter),
			serializationmetrics.CountingSerializerMiddleware(meter),
		)...,
	)
}

// ResolveDeserializer builds a value deserializer for the given serialization
// config, validating the encoding/provider and registering every deserializer
// provider so the message's schema headers route to the right one.
func ResolveDeserializer(providers serialization.Providers, cfg config.SerializationConfig) (serialization.Deserializer, error) {
	if _, err := serialization.ParseEncoding(cfg.Encoding); err != nil {
		return nil, err
	}
	if _, err := serialization.ParseProvider(cfg.Provider); err != nil {
		return nil, err
	}
	return serialization.NewDeserializer(
		providers.Deserializers,
		transfer.DeserializerMiddlewares(cfg.Compress, cfg.Base64)...,
	)
}

// ResolveCollectionSerializer builds a collection serializer for the given
// serialization config, resolving the provider and wrapping it with the
// transfer (compress + base64) and metrics middlewares.
func ResolveCollectionSerializer(providers serialization.Providers, cfg config.SerializationConfig, meter metrics.Meter) (serialization.CollectionSerializer, error) {
	encoding, err := serialization.ParseEncoding(cfg.Encoding)
	if err != nil {
		return nil, err
	}
	provider, err := serialization.ParseProvider(cfg.Provider)
	if err != nil {
		return nil, err
	}
	cp, err := providers.CollectionSerializerFor(encoding, provider)
	if err != nil {
		return nil, err
	}
	return serialization.NewCollectionSerializer(
		cp,
		append(
			transfer.CollectionSerializerMiddlewares(cfg.Compress, cfg.Base64),
			serializationmetrics.TimingCollectionSerializerMiddleware(meter),
			serializationmetrics.CountingCollectionSerializerMiddleware(meter),
		)...,
	)
}

// ResolveCollectionDeserializer builds a collection deserializer for the given
// serialization config, validating the encoding/provider and registering every
// collection deserializer provider so the schema key routes to the right one.
func ResolveCollectionDeserializer(providers serialization.Providers, cfg config.SerializationConfig) (serialization.CollectionDeserializer, error) {
	if _, err := serialization.ParseEncoding(cfg.Encoding); err != nil {
		return nil, err
	}
	if _, err := serialization.ParseProvider(cfg.Provider); err != nil {
		return nil, err
	}
	return serialization.NewCollectionDeserializer(
		providers.CollectionDeserializers,
		transfer.CollectionDeserializerMiddlewares(cfg.Compress, cfg.Base64)...,
	)
}
