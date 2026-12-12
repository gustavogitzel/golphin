package golphin

// AggregateInstance is the envelope of a loaded aggregate: root + version.
type AggregateInstance[ID AggregateID, A AggregateRoot[ID]] struct {
	Root    A
	Version Version
}
