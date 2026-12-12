package eventstore

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/serialization"
)

// FindLatestVersion returns the latest version of the aggregate's stream.
func FindLatestVersion(ctx context.Context, s *EventStore, id golphin.AggregateID) (golphin.Version, error) {
	execution := FindLatestFunc(func(ctx context.Context, id EventStoreID, aggregateID golphin.AggregateID) (golphin.Version, error) {
		return s.findLatestVersionRaw(ctx, aggregateID)
	})
	for i := len(s.middlewares) - 1; i >= 0; i-- {
		if s.middlewares[i].FindLatestVersion != nil {
			execution = s.middlewares[i].FindLatestVersion(execution)
		}
	}
	return execution(ctx, s.id, id)
}

// AppendToStream serializes and appends the events of the given stream version.
func AppendToStream[ID golphin.AggregateID, E golphin.Event](ctx context.Context, s *EventStore, esv golphin.EventStreamVersion[ID, E]) error {
	if len(esv.Events) == 0 {
		return nil
	}
	metadata, err := s.aggregateRegistry.FindByAggregateID(esv.AggregateID)
	if err != nil {
		return err
	}
	key, err := metadata.KeyOf(esv.AggregateID)
	if err != nil {
		return err
	}
	data, err := s.serializer.SerializeCollection(ctx, esv.Events)
	if err != nil {
		return EventStoreSerializerError{StreamID: key, Cause: err}
	}
	raw := RawEventStreamVersion{
		StreamID:             key,
		Version:              esv.Version,
		Schema:               data.SchemaKey().String(),
		Data:                 data.Data,
		TotalEvents:          len(esv.Events),
		FirstEventOccurredOn: esv.Events[0].OccurredOn(),
		LastEventOccurredOn:  esv.Events[len(esv.Events)-1].OccurredOn(),
	}
	execution := AppendFunc(func(ctx context.Context, id EventStoreID, aggregateID golphin.AggregateID, raw RawEventStreamVersion) error {
		return s.appendRaw(ctx, aggregateID, raw, metadata, key)
	})
	for i := len(s.middlewares) - 1; i >= 0; i-- {
		if s.middlewares[i].AppendToStream != nil {
			execution = s.middlewares[i].AppendToStream(execution)
		}
	}
	return execution(ctx, s.id, esv.AggregateID, raw)
}

// LoadEventStream loads the full stream of an aggregate.
func LoadEventStream[ID golphin.AggregateID, E golphin.Event](ctx context.Context, s *EventStore, id ID) (golphin.EventStream[ID, E], error) {
	return loadStream[ID, E](ctx, s, id,
		func(ctx context.Context, key golphin.AggregateKey) ([]RawEventStreamVersion, error) {
			return s.repository.ReadStream(ctx, key)
		},
		func(d EventStoreMiddleware) LoadMiddleware { return d.LoadEventStream },
	)
}

// LoadEventStreamAfterVersion loads the stream versions after the given version.
func LoadEventStreamAfterVersion[ID golphin.AggregateID, E golphin.Event](ctx context.Context, s *EventStore, id ID, version golphin.Version) (golphin.EventStream[ID, E], error) {
	return loadStream[ID, E](ctx, s, id,
		func(ctx context.Context, key golphin.AggregateKey) ([]RawEventStreamVersion, error) {
			return s.repository.ReadStreamAfterVersion(ctx, key, version)
		},
		func(d EventStoreMiddleware) LoadMiddleware { return d.LoadEventStreamAfterVersion },
	)
}

// LoadEventStreamUpToVersion loads the stream versions up to the given version.
func LoadEventStreamUpToVersion[ID golphin.AggregateID, E golphin.Event](ctx context.Context, s *EventStore, id ID, version golphin.Version) (golphin.EventStream[ID, E], error) {
	return loadStream[ID, E](ctx, s, id,
		func(ctx context.Context, key golphin.AggregateKey) ([]RawEventStreamVersion, error) {
			return s.repository.ReadStreamUpToVersion(ctx, key, version)
		},
		func(d EventStoreMiddleware) LoadMiddleware { return d.LoadEventStreamUpToVersion },
	)
}

// LoadEventStreamRange loads the stream versions in the given inclusive range.
func LoadEventStreamRange[ID golphin.AggregateID, E golphin.Event](ctx context.Context, s *EventStore, id ID, r golphin.VersionRange) (golphin.EventStream[ID, E], error) {
	return loadStream[ID, E](ctx, s, id,
		func(ctx context.Context, key golphin.AggregateKey) ([]RawEventStreamVersion, error) {
			return s.repository.ReadStreamRange(ctx, key, r)
		},
		func(d EventStoreMiddleware) LoadMiddleware { return d.LoadEventStreamRange },
	)
}

func loadStream[ID golphin.AggregateID, E golphin.Event](
	ctx context.Context,
	s *EventStore,
	id ID,
	read func(ctx context.Context, key golphin.AggregateKey) ([]RawEventStreamVersion, error),
	mwSelector func(EventStoreMiddleware) LoadMiddleware,
) (golphin.EventStream[ID, E], error) {
	execution := LoadFunc(func(ctx context.Context, id EventStoreID, aggregateID golphin.AggregateID) ([]RawEventStreamVersion, error) {
		return s.readRaw(ctx, aggregateID, read)
	})
	for i := len(s.middlewares) - 1; i >= 0; i-- {
		if mw := mwSelector(s.middlewares[i]); mw != nil {
			execution = mw(execution)
		}
	}
	raws, err := execution(ctx, s.id, id)
	if err != nil {
		return golphin.EventStream[ID, E]{}, err
	}
	return toEventStream[ID, E](ctx, s, id, raws)
}

func toEventStream[ID golphin.AggregateID, E golphin.Event](ctx context.Context, s *EventStore, id ID, raws []RawEventStreamVersion) (golphin.EventStream[ID, E], error) {
	stream := golphin.NewEventStream[ID, E](id)
	for _, raw := range raws {
		events, err := deserialize[E](ctx, s, raw)
		if err != nil {
			return stream, err
		}
		esv := golphin.EventStreamVersion[ID, E]{AggregateID: id, Version: raw.Version, Events: events}
		stream, err = stream.Add(esv)
		if err != nil {
			return stream, err
		}
	}
	return stream, nil
}

func deserialize[E golphin.Event](ctx context.Context, s *EventStore, raw RawEventStreamVersion) ([]E, error) {
	key, err := serialization.ParseSchemaKey(raw.Schema)
	if err != nil {
		return nil, EventStoreDeserializerError{StreamID: raw.StreamID, Schema: raw.Schema, Cause: err}
	}
	data := serialization.SerializedData{
		Data:          raw.Data,
		Encoding:      key.Encoding,
		Provider:      key.Provider,
		SchemaType:    key.SchemaType,
		SchemaVersion: key.SchemaVersion,
	}
	var events []E
	if err := s.deserializer.DeserializeCollection(ctx, data, &events); err != nil {
		return nil, EventStoreDeserializerError{StreamID: raw.StreamID, Schema: raw.Schema, Cause: err}
	}
	return events, nil
}
