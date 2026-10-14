package contracts

import "github.com/stremovskyy/relay"

var (
	Square = relay.Op[int64, int64]("squares", "square", "v1", relay.ReadOnly())
	Sum    = relay.Op[[]int64, Result]("totals", "sum", "v1", relay.ReadOnly())
)

var SumOfSquares = relay.MustDefine(
	"sum-of-squares",
	"v1",
	func(b *relay.Builder, numbers relay.Ref[[]int64]) relay.Plan[Result] {
		squares := relay.Each(b, Square, numbers)
		result := relay.CallTask(b, Sum, squares)

		return relay.Plan[Result]{Result: result}
	},
)
