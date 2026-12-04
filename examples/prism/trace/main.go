package main

import (
	"log"
	"os"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/nested"
	"github.com/stremovskyy/relay/examples/prism/optics"
)

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	service := relay.NewService("trace")
	var mirror nested.Child[prism.Reflection, prism.Reflection]
	prism.Trace.On(service).Bind(func(call relay.Call, b prism.Band) (prism.Plane, error) {
		start := time.Now()
		result, err := optics.Trace(call.Context(), b, func(r prism.Reflection) (prism.Reflection, error) {
			reflected, id, err := mirror.Run(call, "reflection", r)
			reflected.MirrorRun = id

			return reflected, err
		})
		result.Worker = name
		result.Attempt = call.Attempt()
		result.Micros = time.Since(start).Microseconds()

		return result, err
	})
	plan := relay.Pipe[prism.Reflection, prism.Reflection]("bounce").Then(prism.Reflect).MustBuild()

	if err := mirror.Serve(service, 4, plan); err != nil {
		log.Fatal(err)
	}
}
