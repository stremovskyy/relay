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
	contracts.Sum.On(service).Bind(chaos.Wrap(relay.Func(addNumbers)))

	if err := worker.Serve(service); err != nil {
		log.Fatal(err)
	}
}

func addNumbers(numbers []int) int {
	total := 0

	for _, n := range numbers {
		total += n
	}

	fmt.Printf("Adding %v = %d\n", numbers, total)

	return total
}
