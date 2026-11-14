// Package contracts describes the operations offered by the two services.
package contracts

import "github.com/stremovskyy/relay"

const (
	SquareService = "square"
	SumService    = "sum"
)

var (
	// Use individual claims so both replicas can pick up work from this two-item batch.
	Square = relay.NewOperation[int, int](SquareService, "square")
	Sum    = relay.NewOperation[[]int, int](SumService, "sum").ReadOnly()
)
