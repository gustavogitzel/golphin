package commandbus

import "time"

// CommandBase is the shared command envelope: identity, timestamp and metadata.
// Concrete commands embed it and only implement AggregateID() (which carries the
// aggregate id) plus their own payload fields, avoiding re-implementing the
// Command plumbing. CreatedOn is stored as a time.Time; a domain that prefers a
// unix-millis int64 (e.g. for an Avro field) can adapt it in its own base.
type CommandBase struct {
	CommandIDValue CommandID
	CreatedOnValue time.Time
	MetadataValue  map[string]string
}

// CommandID implements Command.
func (b CommandBase) CommandID() CommandID { return b.CommandIDValue }

// CreatedOn implements Command.
func (b CommandBase) CreatedOn() time.Time { return b.CreatedOnValue }

// Metadata implements Command.
func (b CommandBase) Metadata() map[string]string { return b.MetadataValue }

// NewCommandBase builds a CommandBase with a fresh command id and the current
// time.
func NewCommandBase() CommandBase {
	return CommandBase{
		CommandIDValue: NewCommandID(),
		CreatedOnValue: time.Now(),
		MetadataValue:  map[string]string{},
	}
}
