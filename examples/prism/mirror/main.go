package main

import (
	"log"
	"os"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/nested"
)

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	service := relay.NewService("mirror")
	var vectors nested.Child[prism.Reflection, prism.Reflection]
	prism.Reflect.On(service).Bind(func(call relay.Call, r prism.Reflection) (prism.Reflection, error) {
		result, id, err := vectors.Run(call, "vectors", r)
		result.Mirror, result.VectorRun = name, id

		return result, err
	})
	// R = D - (2 × D·N) N
	plan := relay.Pipe[prism.Reflection, prism.Reflection]("vectors").
		Then(prism.Dot).
		Then(prism.Scale).
		Then(prism.Subtract).
		MustBuild()

	if err := vectors.Serve(service, 8, plan); err != nil {
		log.Fatal(err)
	}
}
