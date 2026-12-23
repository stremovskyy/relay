// The page runs a fresh instance in a web worker for every calculation.
package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"syscall/js"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/adapters/memory"
)

func emit(event string, value int) {
	js.Global().Call("postMessage", map[string]any{"event": event, "value": value})
}

func main() {
	if err := calculate(); err != nil {
		fmt.Println(err)
		emit("error", 0)
	}
}

func calculate() error {
	numbers := make([]int, 2)
	if len(os.Args) != 4 {
		return fmt.Errorf("expected two numbers and a fault mode")
	}
	for i := range numbers {
		v, err := strconv.Atoi(os.Args[i+1])
		if err != nil || v < 1 || v > 99 {
			return fmt.Errorf("expected whole numbers from 1 to 99")
		}
		numbers[i] = v
	}
	retry := os.Args[3] == "retry"
	var calls atomic.Int32
	service := relay.NewService("math")
	square := relay.NewOperation(service, "square", relay.Func(func(n int) int {
		calls.Add(1)
		emit("square", n)
		return n * n
	})).ReadOnly()
	sum := relay.NewOperation(service, "sum", func(call relay.Call, values []int) (int, error) {
		emit("sum", call.Attempt())
		if retry && call.Attempt() == 1 {
			emit("busy", 1)
			return 0, relay.Retry("busy", 850*time.Millisecond)
		}
		return values[0] + values[1], nil
	}).ReadOnly()
	flow := relay.Pipe[[]int, int]("sum-of-squares").Each(square).Then(sum).MustBuild()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	node, err := relay.NewNode(memory.Config("browser")).Service(service).Build()
	if err != nil {
		return err
	}
	client, err := relay.Register(node, flow)
	if err != nil {
		return err
	}
	if err := node.Start(ctx); err != nil {
		return err
	}
	defer node.Stop()
	run, err := client.ForTenant("demo").WithInput(numbers).Submit(ctx)
	if err != nil {
		return err
	}
	result, err := run.Wait(ctx)
	if err != nil {
		return err
	}
	snap, err := run.Snapshot(ctx)
	if err != nil {
		return err
	}
	emit("calls", int(calls.Load()))
	emit("attempts", int(snap.Steps[flow.Definition().Result].Attempt))
	emit("result", result)
	return nil
}
