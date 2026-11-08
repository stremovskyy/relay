package main

import (
	"fmt"
	"log"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/distributed/contracts"
	"github.com/stremovskyy/relay/examples/distributed/worker"
)

func main() {
	service := relay.NewService(contracts.SquareService)
	contracts.Square.On(service).BindFunc(squareNumber)

	if err := worker.Serve(service, contracts.SumOfSquares); err != nil {
		log.Fatal(err)
	}
}

func squareNumber(n int) int {
	// Give the second replica time to claim the other item in this tiny batch.
	time.Sleep(500 * time.Millisecond)
	result := n * n
	fmt.Printf("%d squared = %d\n", n, result)

	return result
}
