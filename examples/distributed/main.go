package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/hibiken/asynq"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stremovskyy/relay"
)

// All three processes use the same plan. Each binds only its own handler.
var (
	square = relay.NewOperation[int, int]("square", "square")
	sum    = relay.NewOperation[[]int, int]("sum", "sum").ReadOnly()
)

var sumOfSquares = relay.Pipe[[]int, int]("sum-of-squares").
	Each(square).
	Then(sum).
	MustBuild()

func squareNumber(n int) int {
	// Make the overlap between the two workers visible in this tiny example.
	time.Sleep(500 * time.Millisecond)
	result := n * n
	fmt.Printf("%d squared = %d\n", n, result)

	return result
}

func addNumbers(numbers []int) int {
	total := 0

	for _, n := range numbers {
		total += n
	}

	fmt.Printf("Adding %v = %d\n", numbers, total)

	return total
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	db, err := sql.Open("pgx", "postgres://relay@postgres/relay?sslmode=disable")
	if err != nil {
		return err
	}

	defer db.Close()

	client := asynq.NewClient(redis)
	defer client.Close()

	service := relay.NewService(os.Getenv("SERVICE"))
	config, err := workerConfig(service.Name, db, client)
	if err != nil {
		return err
	}

	switch service.Name {
	case "square":
		square.On(service).BindFunc(squareNumber)
		node, err := relay.NewNode(config).Service(service).Workflow(sumOfSquares).Build()
		if err != nil {
			return err
		}

		return node.Serve(ctx)

	case "sum":
		sum.On(service).BindFunc(addNumbers)
		node, err := relay.NewNode(config).Service(service).Build()
		if err != nil {
			return err
		}

		return calculate(ctx, node)

	default:
		return fmt.Errorf("expected SERVICE=square or SERVICE=sum")
	}
}

func calculate(ctx context.Context, node *relay.Node) error {
	calculator, err := relay.Register(node, sumOfSquares)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	if err := node.Start(ctx); err != nil {
		return err
	}

	defer node.Stop()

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
