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
	prism.Calculate.On(service).Bind(func(_ relay.Call, e prism.Expression) (prism.Number, error) {
		n := prism.Number{Expression: e, Worker: name}

		switch e.Op {
		case "+":
			n.Value = e.A + e.B
		case "-":
			n.Value = e.A - e.B
		case "*":
			n.Value = e.A * e.B
		default:
			return n, relay.Reject("invalid_operator")
		}

		return n, nil
	})

	if err := worker.ServeWith(service, 3, 5*time.Millisecond); err != nil {
		log.Fatal(err)
	}
}
