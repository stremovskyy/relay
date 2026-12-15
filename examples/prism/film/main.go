package main

import (
	"log"
	"os"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/chaos"
	"github.com/stremovskyy/relay/examples/infra/worker"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/contracts"
	"github.com/stremovskyy/relay/examples/prism/control"
	"github.com/stremovskyy/relay/examples/prism/optics"
)

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	service := relay.NewService("film")
	activity := control.Track(service.Name, name)
	defer activity.Close()

	contracts.Develop.On(service).Bind(chaos.Wrap(func(call relay.Call, planes []prism.Plane) (prism.Tile, error) {
		if len(planes) > 0 {
			defer activity.Begin(planes[0].Frame, call.RunID(), "develop", 1)()
		}

		result, err := optics.Develop(planes)
		result.Film = name

		return result, contracts.Failure(err)
	}))

	if err := worker.ServeWith(service, control.Slots[service.Name], control.BrokerPoll); err != nil {
		log.Fatal(err)
	}
}
