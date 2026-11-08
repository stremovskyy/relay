package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/distributed/contracts"
	"github.com/stremovskyy/relay/store/sqlstore"
)

func main() {
	if err := calculate(); err != nil {
		log.Fatal(err)
	}
}

func calculate() error {
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}

	defer db.Close()

	journal, err := sqlstore.New(db, sqlstore.PostgreSQL)
	if err != nil {
		return err
	}

	// The sum worker picks up requests from its own journal.
	client, err := relay.NewClient(relay.Config{
		Namespace: os.Getenv("RELAY_NAMESPACE"),
		Service:   contracts.SumService,
		Store:     journal,
	})
	if err != nil {
		return err
	}

	calculator, err := relay.Register(client, contracts.SumOfSquares)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	numbers := []int{5, 12}
	run, err := calculator.ForTenant("demo").WithInput(numbers).Submit(ctx)
	if err != nil {
		return err
	}

	result, err := run.Wait(ctx)
	if err != nil {
		return err
	}

	fmt.Printf("Sum of squares of %v = %d\n", numbers, result)

	return nil
}
