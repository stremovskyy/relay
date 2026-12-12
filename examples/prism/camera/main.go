package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/chaos"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/control"
	"github.com/stremovskyy/relay/examples/prism/nested"
)

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	service := relay.NewService("camera")
	activity := control.Track(service.Name, name)
	defer activity.Close()

	var exposure nested.Child[[]prism.Band, prism.Tile]
	prism.Expose.On(service).Bind(chaos.Wrap(func(call relay.Call, patch prism.Patch) (prism.Tile, error) {
		defer activity.Begin(patch.Frame, call.RunID(), "expose", 1)()

		bands := make([]prism.Band, 3)

		for c := range bands {
			bands[c] = prism.Band{Patch: patch, Channel: c}
		}

		ctx, cancel := context.WithTimeout(call.Context(), 15*time.Second)
		defer cancel()

		tile, id, err := exposure.RunContext(ctx, call, patch.Frame, "exposure", bands)
		tile.Camera, tile.Exposure = name, id

		return tile, err
	}))
	plan := relay.Pipe[[]prism.Band, prism.Tile]("exposure").
		Each(prism.Trace).
		Then(prism.Develop).
		MustBuild()

	if err := exposure.Serve(service, activity, plan); err != nil {
		log.Fatal(err)
	}
}
