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

	service := relay.NewService("camera")
	var exposure nested.Child[[]prism.Band, prism.Tile]
	prism.Expose.On(service).Bind(func(call relay.Call, patch prism.Patch) (prism.Tile, error) {
		bands := make([]prism.Band, 3)

		for c := range bands {
			bands[c] = prism.Band{Patch: patch, Channel: c}
		}

		tile, id, err := exposure.Run(call, "exposure", bands)
		tile.Camera, tile.Exposure = name, id

		return tile, err
	})
	plan := relay.Pipe[[]prism.Band, prism.Tile]("exposure").
		Each(prism.Trace).
		Then(prism.Develop).
		MustBuild()

	if err := exposure.Serve(service, prism.Slots[service.Name], plan); err != nil {
		log.Fatal(err)
	}
}
