package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/distributed/contracts"
	"github.com/stremovskyy/relay/examples/distributed/worker"
)

func main() {
	if err := serve(); err != nil {
		log.Fatal(err)
	}
}

func serve() error {
	node, closeConnections, err := worker.Open(relay.NewService("caller"))
	if err != nil {
		return err
	}

	defer closeConnections()

	sumOfSquares := relay.Pipe[[]int, int]("sum-of-squares").
		Each(contracts.Square).
		Then(contracts.Sum).
		MustBuild()

	calculator, err := relay.Register(node, sumOfSquares)
	if err != nil {
		return err
	}

	server := &http.Server{
		Addr:              ":8080",
		Handler:           routes(node, calculator),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       time.Minute,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Keep the scheduler alive across requests. Stop both servers if either fails.
	httpDone := make(chan error, 1)
	go func() {
		httpDone <- server.ListenAndServe()
		stop()
	}()

	workerErr := node.Serve(ctx)
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdown); err != nil {
		return err
	}

	if err := <-httpDone; !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return workerErr
}
