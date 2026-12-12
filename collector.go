package golphin

import "context"

// EventStreamCollector receives an event stream version for persistence or
// distribution. It is the simple, function-shaped collector used by
// EventSourcedInstance.CollectChanges (the synchronous sugar) and EventDriven.
// The richer CommandEventStreamCollector (a struct, in package eventsourcing) is
// used by EventSourcedCommandHandler, where append and dispatch are orchestrated
// separately according to the dispatcher behavior and dispatch targets.
type EventStreamCollector[ID AggregateID, E Event] func(ctx context.Context, esv EventStreamVersion[ID, E]) error
