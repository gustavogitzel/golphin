package logging

import "github.com/gustavogitzel/golphin/commandbus"

// aggregateKey renders "type:id" for the dispatched command, falling back to a
// best-effort concatenation when the id's AggregateType() and metadata name
// disagree.
func aggregateKey(command commandbus.DispatchedCommand) string {
	if key, err := command.AggregateMetadata.KeyOf(command.Command.AggregateID()); err == nil {
		return key.String()
	}
	return command.AggregateMetadata.Name + ":" + command.Command.AggregateID().String()
}
