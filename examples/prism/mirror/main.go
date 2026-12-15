package main

import (
	"log"
	"os"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/chaos"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/algebra"
	"github.com/stremovskyy/relay/examples/prism/contracts"
	"github.com/stremovskyy/relay/examples/prism/control"
	"github.com/stremovskyy/relay/examples/prism/nested"
)

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	service := relay.NewService("mirror")
	activity := control.Track(service.Name, name)
	defer activity.Close()

	// Direction D / √(D·D) or reflection D − 2(D·N)N.
	plan := relay.Pipe[prism.Packet, prism.Packet]("vectors").
		Then(contracts.Dot).
		Then(contracts.Factor).
		Then(contracts.Apply).
		MustBuild()

	var vectors nested.Child[prism.Packet, prism.Packet]
	contracts.Transform.On(service).Bind(chaos.Wrap(func(call relay.Call, r prism.Packet) (prism.Packet, error) {
		if !r.Valid() {
			return r, relay.Reject("invalid_packet")
		}

		op := "reflect"

		if r.Unit {
			op = "normalize"
		}

		defer activity.Begin(r.Frame, call.RunID(), op, 1)()

		if r.Level == prism.Mirror {
			algebra.Local(&r)
			r.Mirror = name

			return r, nil
		}

		result, id, err := vectors.Run(call, r.Frame, "vectors", r)
		result.Mirror, result.VectorRun = name, id

		return result, err
	}))

	if err := vectors.Serve(service, activity, plan); err != nil {
		log.Fatal(err)
	}
}
