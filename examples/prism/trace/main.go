package main

import (
	"log"
	"os"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/chaos"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/contracts"
	"github.com/stremovskyy/relay/examples/prism/control"
)

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	broker := control.Open()
	defer broker.Close()

	service := relay.NewService("trace")
	activity := control.Track(service.Name, name)
	defer activity.Close()

	plan := relay.Pipe[prism.Packet, prism.Packet]("ray-math").Then(contracts.Transform).MustBuild()

	t := tracer{name: name, activity: activity, broker: broker}
	contracts.Trace.On(service).Bind(chaos.Wrap(t.trace))

	if err := t.mirror.Serve(service, activity, plan); err != nil {
		log.Fatal(err)
	}
}
