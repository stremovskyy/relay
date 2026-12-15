package main

import (
	"log"
	"os"
	"strconv"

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

	service := relay.NewService("vector")
	activity := control.Track(service.Name, name)
	defer activity.Close()

	plan := relay.Pipe[[]prism.Columns, []prism.Values]("arithmetic").Each(contracts.Calculate).MustBuild()

	var scalar nested.Child[[]prism.Columns, []prism.Values]
	bind := func(op relay.Operation[prism.Packet, prism.Packet], stage string) {
		op.On(service).Bind(chaos.Wrap(func(call relay.Call, p prism.Packet) (prism.Packet, error) {
			defer activity.Begin(p.Frame, call.RunID(), stage, 1)()

			batch := 0
			err := algebra.Step(&p, stage, name, func(input []prism.Columns) ([]prism.Values, string, error) {
				batch++

				for i := range input {
					input[i].Frame = p.Frame
				}

				return scalar.Run(call, p.Frame, "batch-"+strconv.Itoa(batch), input)
			})

			return p, contracts.Failure(err)
		}))
	}
	bind(contracts.Dot, "dot")
	bind(contracts.Factor, "factor")
	bind(contracts.Apply, "apply")

	if err := scalar.Serve(service, activity, plan); err != nil {
		log.Fatal(err)
	}
}
