// Package contracts declares the operations shared by Prism services.
package contracts

import (
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
)

func child[I, O any](service, name string) relay.Operation[I, O] {
	return relay.NewOperation[I, O](service, name).ReadOnly().WithAttemptTimeout(time.Minute)
}

var (
	Expose  = child[prism.Patch, prism.Tile]("camera", "expose")
	Trace   = child[prism.Band, prism.Plane]("trace", "trace-band").WithAttemptTimeout(2 * time.Hour)
	Develop = relay.NewOperation[[]prism.Plane, prism.Tile]("film", "develop").ReadOnly()

	Transform = child[prism.Packet, prism.Packet]("mirror", "transform")
	Dot       = child[prism.Packet, prism.Packet]("vector", "dot")
	Factor    = child[prism.Packet, prism.Packet]("vector", "factor")
	Apply     = child[prism.Packet, prism.Packet]("vector", "apply")
	Calculate = relay.NewOperation[prism.Columns, prism.Values]("scalar", "calculate").ReadOnly()
)

// Failure rejects invalid render data and preserves child workflow errors.
func Failure(err error) error {
	if invalid, ok := err.(prism.Invalid); ok {
		return relay.Reject(string(invalid))
	}

	return err
}
