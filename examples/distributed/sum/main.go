package main

import (
	"fmt"
	"log"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/distributed/contracts"
	"github.com/stremovskyy/relay/examples/distributed/worker"
)

func main() {
	service := relay.NewService(contracts.SumService)
	contracts.Sum.On(service).BindFunc(addNumbers)

	if err := worker.Serve(service, contracts.SumOfSquares); err != nil {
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
