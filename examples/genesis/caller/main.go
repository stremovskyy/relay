package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/contracts"
	"github.com/stremovskyy/relay/examples/infra/worker"
)

func main() {
	if err := serve(); err != nil {
		log.Fatal(err)
	}
}

func serve() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	service := relay.NewService("caller")
	c := controller{}
	save := relay.NewOperation[[]genesis.Result, int](service, "commit").BindAtomic(c.commit)
	step := relay.Pipe[genesis.Snapshot, int]("gravity-step").
		Then(contracts.BuildTree).
		Each(contracts.Compute).
		Then(save).
		MustBuild()

	node, db, closeConnections, err := worker.Connect(service, 2, 12*time.Millisecond)
	if err != nil {
		return err
	}

	defer closeConnections()

	flow, err := relay.Register(node, step)
	if err != nil {
		return err
	}

	restore, err := relay.Register(node, relay.Pipe[genesis.Snapshot, []genesis.Block]("restore-tree").
		Then(contracts.BuildTree).MustBuild())
	if err != nil {
		return err
	}

	more, err := relay.Register(
		node,
		relay.Pipe[[]genesis.Block, int]("gravity-page").Each(contracts.Compute).Then(save).MustBuild(),
	)
	if err != nil {
		return err
	}

	repair, err := relay.Register(
		node,
		relay.Pipe[[]genesis.Block, []genesis.Result]("restore-vectors").Each(contracts.Compute).MustBuild(),
	)
	if err != nil {
		return err
	}

	if err = reset(ctx, db, 1000, 128, true); err != nil {
		return err
	}

	cache := redis.NewClient(&redis.Options{Addr: os.Getenv("REDIS_ADDR")})
	defer cache.Close()

	c = controller{
		db:      db,
		cache:   cache,
		flow:    flow.ForTenant("demo"),
		restore: restore.ForTenant("demo"),
		more:    more.ForTenant("demo"),
		repair:  repair.ForTenant("demo"),
	}
	server := &http.Server{
		Addr:         ":8080",
		Handler:      c.routes(),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 30 * time.Second,
	}
	httpDone := make(chan error, 1)
	go func() {
		httpDone <- server.ListenAndServe()
		stop()
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)

		for ctx.Err() == nil {
			err := c.advance(ctx)

			switch {
			case err == nil, errors.Is(err, errSuperseded):
			case errors.Is(err, sql.ErrNoRows):
				time.Sleep(160 * time.Millisecond)

			case ctx.Err() == nil:
				log.Print(err)
				time.Sleep(time.Second)
			}
		}
	}()
	err = node.Serve(ctx)
	stop()
	_ = server.Close()
	<-done

	if httpErr := <-httpDone; !errors.Is(httpErr, http.ErrServerClosed) {
		return httpErr
	}

	return err
}
