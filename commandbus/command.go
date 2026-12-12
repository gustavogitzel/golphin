package commandbus

import (
	"time"
	"uuid"

	"github.com/gustavogitzel/golphin"
)

// CommandID uniquely identifies a command.
type CommandID string

// NewCommandID generates a new CommandID (UUID v4).
func NewCommandID() CommandID {
	return CommandID(uuid.NewV4().String())
}

// Command is the base (non-generic) interface for every command.
// AggregateID identifies the target aggregate. Commands are NOT routed by a
// string: registries route by reflect.Type (see WithHandler[C]).
// The concrete command type in the user's domain keeps the strong aggregate id
// (e.g. OrderID() OrderID).
type Command interface {
	AggregateID() golphin.AggregateID
	CommandID() CommandID
	CreatedOn() time.Time
	Metadata() map[string]string
}

// DispatchedCommand wraps a command with its aggregate metadata and dispatch time.
type DispatchedCommand struct {
	Command           Command
	DispatchedOn      time.Time
	AggregateMetadata golphin.AggregateMetadata
}

// HandledCommand wraps a DispatchedCommand with the handling time.
type HandledCommand struct {
	Dispatched DispatchedCommand
	HandledOn  time.Time
}

// Handled wraps the dispatched command with the current handling time.
func (d DispatchedCommand) Handled() HandledCommand {
	return HandledCommand{Dispatched: d, HandledOn: time.Now()}
}
