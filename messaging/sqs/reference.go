package sqs

import (
	"time"

	"github.com/gustavogitzel/golphin/messaging"
)

// SQSMessageReference is the SQS-specific MessageReference: it carries the
// message id and the receipt handle so the consumer can commit (delete) it.
type SQSMessageReference struct {
	id            messaging.MessageID
	key           messaging.MessageKey
	receiptHandle string
	polledOn      time.Time
}

// NewSQSMessageReference builds a reference from a received SQS message. When
// key is empty the id is used as the key (SQS messages have no routing key).
func NewSQSMessageReference(id messaging.MessageID, key messaging.MessageKey, receiptHandle string, polledOn time.Time) SQSMessageReference {
	if key == "" {
		key = messaging.MessageKey(id)
	}
	return SQSMessageReference{
		id:            id,
		key:           key,
		receiptHandle: receiptHandle,
		polledOn:      polledOn,
	}
}

func (r SQSMessageReference) ID() messaging.MessageID { return r.id }
func (r SQSMessageReference) Key() messaging.MessageKey {
	return r.key
}

// ReceiptHandle returns the SQS receipt handle used to delete the message.
func (r SQSMessageReference) ReceiptHandle() string { return r.receiptHandle }

// PolledOn returns when the message was polled.
func (r SQSMessageReference) PolledOn() time.Time { return r.polledOn }

// toSQSMessageReference casts a MessageReference, failing if it is not an
// SQSMessageReference.
func toSQSMessageReference(ref messaging.MessageReference) (SQSMessageReference, bool) {
	s, ok := ref.(SQSMessageReference)
	return s, ok
}
