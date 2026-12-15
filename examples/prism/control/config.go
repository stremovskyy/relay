package control

import (
	"time"

	"github.com/stremovskyy/relay/examples/prism"
)

// BrokerPoll controls how often an idle Prism replica checks its Redis queue.
const BrokerPoll = 10 * time.Millisecond

// Slots is the per-replica concurrency used by both Relay and the broker.
// Camera has one slot beyond a full tile window.
var Slots = map[string]int{
	"caller": 4, "camera": prism.MaxWindow + 1, "trace": 4, "mirror": 8, "vector": 8, "scalar": 3, "film": 2,
}
