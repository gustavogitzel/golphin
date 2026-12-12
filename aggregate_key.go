package golphin

import "strings"

// AggregateKey uniquely identifies an aggregate as "type:id".
type AggregateKey struct {
	AggregateType string
	AggregateID   string
}

const aggregateKeySeparator = ":"

// String returns the canonical "type:id" form.
func (k AggregateKey) String() string {
	return k.AggregateType + aggregateKeySeparator + k.AggregateID
}

// ParseAggregateKey rebuilds an AggregateKey from "type:id". The aggregate id
// may itself contain the separator; only the first one splits type from id.
func ParseAggregateKey(s string) (AggregateKey, error) {
	parts := strings.SplitN(s, aggregateKeySeparator, 2)
	if len(parts) != 2 {
		return AggregateKey{}, InvalidAggregateKeyError{Key: s}
	}
	return AggregateKey{AggregateType: parts[0], AggregateID: parts[1]}, nil
}
