// This launcher is built in a temporary directory by the Docker examples.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/stremovskyy/relay/examples/infra/host"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	project, err := host.OpenProject("")
	if err != nil {
		return err
	}

	if len(args) == 2 && args[0] == "keys" {
		return project.WriteKeys(args[1])
	}

	if len(args) == 1 && args[0] == "validate-chaos" {
		return project.ValidateChaos()
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if len(args) == 1 && args[0] == "chaos" {
		return project.RunChaos(ctx)
	}

	if len(args) == 2 && args[0] == "dashboard" {
		dashboard, err := host.StartDashboard(project, args[1])
		if err != nil {
			return err
		}

		fmt.Printf("Dashboard at %s (Ctrl+C to remove the demo)\n", dashboard.URL)
		<-ctx.Done()

		return dashboard.Close()
	}

	return fmt.Errorf("expected keys, dashboard, chaos or validate-chaos")
}
