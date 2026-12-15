package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/virtualcpu/assembler"
	"github.com/stremovskyy/relay/examples/virtualcpu/machine"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("expected assembler, cpu or one gate name")
	}

	role := os.Args[1]

	if role == "assembler" {
		log.Fatal(assembler.Serve())
	}

	if role != "cpu" && machine.Gate(strings.ToUpper(role)) == nil {
		log.Fatal("unknown gate")
	}

	if err := serve(role); err != nil {
		log.Fatal(err)
	}
}

func serve(role string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	id, err := os.Hostname()
	if err != nil {
		return err
	}

	service := relay.NewService(role)

	if role != "cpu" {
		bind(service, strings.ToUpper(role), id)
	}

	node, broker, closeConnections, err := connect(ctx, service, id)
	if err != nil {
		return err
	}

	defer closeConnections()

	if role != "cpu" {
		return node.Serve(ctx)
	}

	send, err := register(node)
	if err != nil {
		return err
	}

	if err = node.Start(ctx); err != nil {
		return err
	}

	defer node.Stop()

	return dashboard(ctx, node, send, broker)
}
