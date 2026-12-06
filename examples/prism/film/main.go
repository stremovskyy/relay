package main

import (
	"log"
	"os"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/worker"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/optics"
)

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	service := relay.NewService("film")
	prism.Develop.On(service).Bind(func(_ relay.Call, planes []prism.Plane) (prism.Tile, error) {
		result, err := optics.Develop(planes)
		result.Film = name

		return result, err
	})

	if err := worker.ServeWith(service, prism.Slots[service.Name], 4*time.Millisecond); err != nil {
		log.Fatal(err)
	}
}
