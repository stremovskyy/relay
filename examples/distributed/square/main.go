package main

import (
	"fmt"
	"log"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/distributed/contracts"
	"github.com/stremovskyy/relay/examples/infra/chaos"
	"github.com/stremovskyy/relay/examples/infra/worker"
)

func main() {
	service := relay.NewService(contracts.SquareService)
	contracts.Square.On(service).Bind(chaos.Wrap(relay.Func(slowSquare)))

	if err := worker.Serve(service); err != nil {
		log.Fatal(err)
	}
}

// Give both replicas a chance to claim work in the two-item demo.
func slowSquare(n int) int {
	time.Sleep(500 * time.Millisecond)
	result := squareNumber(n)
	fmt.Printf("%d squared = %d\n", n, result)

	return result
}
