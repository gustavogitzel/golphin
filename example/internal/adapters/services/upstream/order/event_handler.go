// Package order is the upstream service adapter of the Order bounded context:
// event and event-stream handlers that react to consumed messages.
package order

import (
	"context"
	"reflect"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/logging"
)

// LogEventHandler logs every handled event. It demonstrates a trivial in-memory
// event handler (the "memory" side of the event bus routing by event type).
type LogEventHandler struct {
	Log logging.Logger
}

// Handle logs the event.
func (h LogEventHandler) Handle(_ context.Context, event golphin.Event) error {
	h.Log.Info("event handled", "event", reflect.TypeOf(event).String(), "aggregate", event.AggregateID().String())
	return nil
}
