package eventstore

import "fmt"

// EventStoreAccessControl declares the read and write access modes of a store.
type EventStoreAccessControl struct {
	Read  EventStoreReadAccessMode
	Write EventStoreWriteAccessMode
}

// EventStoreReadAccessMode is the read access configuration of a store.
type EventStoreReadAccessMode struct {
	Policy       EventStoreReadAccessPolicy
	AllowFailure bool
	Rewrite      EventStoreRewriteAccessMode
}

// EventStoreWriteAccessMode is the write access configuration of a store.
type EventStoreWriteAccessMode struct {
	Policy       EventStoreWriteAccessPolicy
	AllowFailure bool
	Constraints  EventStoreWriteConstraints
}

// EventStoreRewriteAccessMode is the rewrite access configuration of a store.
type EventStoreRewriteAccessMode struct {
	Policy       EventStoreRewriteAccessPolicy
	AllowFailure bool
}

// EventStoreWriteConstraints limits the size of a stream version.
type EventStoreWriteConstraints struct {
	MaxEventStreamSize               int64
	MaxEventStreamVersionSize        int
	MaxEventStreamVersionSizeInBytes int
}

// NewEventStoreWriteConstraints validates and builds the constraints. A zero
// value for any bound is rejected .
func NewEventStoreWriteConstraints(maxEventStreamSize int64, maxEventStreamVersionSize, maxEventStreamVersionSizeInBytes int) (EventStoreWriteConstraints, error) {
	c := EventStoreWriteConstraints{
		MaxEventStreamSize:               maxEventStreamSize,
		MaxEventStreamVersionSize:        maxEventStreamVersionSize,
		MaxEventStreamVersionSizeInBytes: maxEventStreamVersionSizeInBytes,
	}
	if err := c.validate(); err != nil {
		return EventStoreWriteConstraints{}, err
	}
	return c, nil
}

func (c EventStoreWriteConstraints) validate() error {
	if c.MaxEventStreamSize <= 0 {
		return fmt.Errorf("maxEventStreamSize must be positive: %d", c.MaxEventStreamSize)
	}
	if c.MaxEventStreamVersionSize <= 0 {
		return fmt.Errorf("maxEventStreamVersionSize must be positive: %d", c.MaxEventStreamVersionSize)
	}
	if c.MaxEventStreamVersionSizeInBytes <= 0 {
		return fmt.Errorf("maxEventStreamVersionSizeInBytes must be positive: %d", c.MaxEventStreamVersionSizeInBytes)
	}
	return nil
}

// unlimitedWriteConstraints returns unbounded constraints (the EMPTY
// default with Long/Int MAX_VALUE).
func unlimitedWriteConstraints() EventStoreWriteConstraints {
	return EventStoreWriteConstraints{
		MaxEventStreamSize:               1<<63 - 1,
		MaxEventStreamVersionSize:        1<<31 - 1,
		MaxEventStreamVersionSizeInBytes: 1<<31 - 1,
	}
}
