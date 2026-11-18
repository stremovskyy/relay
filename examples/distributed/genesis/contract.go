// Package genesis defines the gravity service's block contract.
package genesis

import (
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/distributed/genesis/model"
)

const Gravity = "gravity"

var Compute = relay.NewOperation[Block, Result](Gravity, "accelerations").ReadOnly()

type Block struct {
	Session    string
	Step       int
	Digest     string
	Start, End int
}

type Result struct {
	Block        Block
	Worker       string
	Acceleration []model.Vec
}
