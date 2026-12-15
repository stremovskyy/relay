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
	"github.com/stremovskyy/relay/examples/infra/worker"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/contracts"
	"github.com/stremovskyy/relay/examples/prism/control"
)

func main() {
	if err := serve(); err != nil {
		log.Fatal(err)
	}
}

func serve() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	name, err := os.Hostname()
	if err != nil {
		return err
	}

	service := relay.NewService("caller")
	activity := control.Track(service.Name, name)
	defer activity.Close()

	save := relay.NewOperation[prism.Tile, int](
		service,
		"save",
	).BindAtomic(func(tx relay.Transaction, t prism.Tile) (int, error) {
		defer activity.Begin(t.Frame, tx.Call.RunID(), "save", 1)()

		return commit(tx, t)
	})
	render := relay.Pipe[prism.Patch, int]("render-tile").
		Then(contracts.Expose).
		Then(save).
		MustBuild()
	probe := relay.Pipe[prism.Patch, prism.Tile]("probe").
		Then(contracts.Expose).
		MustBuild()

	node, db, closeConnections, err := worker.Connect(service, control.Slots[service.Name], control.BrokerPoll)
	if err != nil {
		return err
	}

	defer closeConnections()

	tiles, err := relay.Register(node, render)
	if err != nil {
		return err
	}

	rays, err := relay.Register(node, probe)
	if err != nil {
		return err
	}

	broker := control.Open()
	defer broker.Close()

	c := controller{
		queues:   &control.Queues{},
		activity: activity,
		broker:   broker,
		db:       db,
		node:     node,
		tiles:    tiles.ForTenant("demo"),
		rays:     rays.ForTenant("demo"),
	}
	initial := prism.Settings{
		Scene: "afterglow", Mode: "split", Level: prism.Bands, Packet: 128, Window: 10, Seconds: 300,
		Width: 960, Size: 96, Samples: 4, Bounces: 8,
	}

	if err := c.reset(ctx, initial, true); err != nil {
		return err
	}

	if err := node.Start(ctx); err != nil {
		return err
	}

	defer node.Stop()

	srv := &http.Server{
		Addr:         ":8080",
		Handler:      c.routes(),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 35 * time.Second,
	}
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe(); stop() }()
	c.schedule(ctx)
	_ = srv.Close()

	if err := <-done; !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return nil
}
