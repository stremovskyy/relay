package relay

import "context"

// Transport delivers bytes to a named service. A successful Publish is NOT a
// durable ownership transfer; Relay's signed application-level ACK provides it.
// Consume must only acknowledge broker delivery after accept returns nil.
type Transport interface {
	Publish(ctx context.Context, service string, body []byte) error
	Consume(ctx context.Context, service string, accept func(context.Context, []byte) error) error
}
