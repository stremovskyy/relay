package main

import (
	"log"
	"os"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/chaos"
	"github.com/stremovskyy/relay/examples/infra/worker"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/control"
)

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	service := relay.NewService("scalar")
	activity := control.Track(service.Name, name)
	defer activity.Close()

	prism.Calculate.On(service).Bind(chaos.Wrap(func(call relay.Call, e prism.Columns) (prism.Values, error) {
		defer activity.Begin(e.Frame, call.RunID(), e.Op, len(e.A))()

		result, err := prism.CalculateColumn(e)
		if err == nil {
			activity.Example(e, result.Data[0])
		}

		result.Worker = name

		return result, err
	}))

	if err := worker.ServeWith(service, prism.Slots[service.Name], prism.BrokerPoll); err != nil {
		log.Fatal(err)
	}
}
