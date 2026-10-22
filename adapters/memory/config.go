// Package memory configures isolated, single-process workers for examples and tests.
package memory

import (
	"github.com/stremovskyy/relay"
	journal "github.com/stremovskyy/relay/store/memory"
	queue "github.com/stremovskyy/relay/transport/memory"
)

// Config creates a fresh in-memory journal and queue. It disables message
// authentication and loses all data on exit. Never use it for shared workers.
func Config(namespace string, workflows ...relay.Definition) relay.Config {
	return relay.Config{
		Namespace:         namespace,
		Store:             journal.New(),
		Transport:         queue.New(),
		UnsafeDevelopment: true,
		Definitions:       workflows,
	}
}
