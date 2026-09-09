package relay

import "context"

// Transport delivers envelopes to a named service. The sender keeps the
// outbox entry until it receives a signed acknowledgement from the receiver.
// Consume may acknowledge broker delivery only after accept returns nil.
type Transport interface {
	Publish(ctx context.Context, service string, body []byte) error
	Consume(ctx context.Context, service string, accept func(context.Context, []byte) error) error
}
