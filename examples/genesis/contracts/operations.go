// Package contracts declares the two remote operations available to the caller.
package contracts

import (
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/genesis"
)

const (
	Tree    = "tree"
	Gravity = "gravity"
)

var (
	BuildTree = relay.NewOperation[genesis.Snapshot, []genesis.Block](Tree, "build-octree").ReadOnly()
	Compute   = relay.NewOperation[genesis.Block, genesis.Result](
		Gravity,
		"accelerations",
	).ReadOnly().
		WithAttemptTimeout(2 * time.Minute)
)

// Failure translates simulation errors at the worker boundary.
func Failure(err error) error {
	switch e := err.(type) {
	case genesis.Invalid:
		return relay.Reject(string(e))
	case genesis.Unavailable:
		return relay.Retry(string(e), time.Second)
	default:
		return err
	}
}
