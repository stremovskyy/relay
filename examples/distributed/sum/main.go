package main

import (
	"fmt"
	"log"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/distributed/contracts"
	"github.com/stremovskyy/relay/examples/infra/chaos"
	"github.com/stremovskyy/relay/examples/infra/worker"
)

func main() {
	service := relay.NewService(contracts.SumService)
	contracts.Sum.On(service).Bind(chaos.Wrap(relay.Func(sum)))

	if err := worker.Serve(service); err != nil {
		log.Fatal(err)
	}
}

func sum(numbers []int) int {
	total := addNumbers(numbers)
	fmt.Printf("Adding %v = %d\n", numbers, total)

	return total
}
