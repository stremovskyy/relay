package main

import (
	"log"
	"os"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/worker"
	"github.com/stremovskyy/relay/examples/prism"
)

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	service := relay.NewService("scalar")
	prism.Calculate.On(service).Bind(func(_ relay.Call, e prism.Columns) (prism.Values, error) {
		result, err := prism.CalculateColumn(e)
		result.Worker = name

		return result, err
	})

	if err := worker.ServeWith(service, prism.Slots[service.Name], 5*time.Millisecond); err != nil {
		log.Fatal(err)
	}
}
