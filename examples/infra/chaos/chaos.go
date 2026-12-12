// Package chaos injects one-shot faults into example handlers in Docker.
package chaos

import (
	"github.com/stremovskyy/relay"
)

// All operations in one worker share a single armed fault.
var beforeAttempt func(relay.Call) error

// Wrap leaves the original handler untouched outside the chaos demo.
func Wrap[I, O any](handler func(relay.Call, I) (O, error)) func(relay.Call, I) (O, error) {
	if beforeAttempt == nil {
		return handler
	}

	return func(call relay.Call, input I) (O, error) {
		if err := beforeAttempt(call); err != nil {
			var zero O

			return zero, err
		}

		return handler(call, input)
	}
}
