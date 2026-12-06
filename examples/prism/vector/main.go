package main

import (
	"log"
	"os"
	"strconv"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/algebra"
	"github.com/stremovskyy/relay/examples/prism/nested"
)

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	service := relay.NewService("vector")
	var scalar nested.Child[[]prism.Columns, []prism.Values]
	bind := func(op relay.Operation[prism.Packet, prism.Packet], stage string) {
		op.On(service).Bind(func(call relay.Call, p prism.Packet) (prism.Packet, error) {
			batch := 0
			err := algebra.Step(&p, stage, name, func(input []prism.Columns) ([]prism.Values, string, error) {
				batch++

				return scalar.Run(call, "batch-"+strconv.Itoa(batch), input)
			})

			return p, err
		})
	}
	bind(prism.Dot, "dot")
	bind(prism.Factor, "factor")
	bind(prism.Apply, "apply")
	plan := relay.Pipe[[]prism.Columns, []prism.Values]("arithmetic").Each(prism.Calculate).MustBuild()

	if err := scalar.Serve(service, prism.Slots[service.Name], plan); err != nil {
		log.Fatal(err)
	}
}
