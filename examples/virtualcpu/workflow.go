package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/chaos"
	"github.com/stremovskyy/relay/examples/virtualcpu/machine"
)

func operation(kind string) relay.Operation[machine.Pins, machine.Signal] {
	return relay.NewOperation[machine.Pins, machine.Signal](strings.ToLower(kind), "bit").ReadOnly()
}

func bind(service *relay.Service, kind, id string) {
	eval := machine.Gate(kind)
	operation(kind).On(service).Bind(chaos.Wrap(func(_ relay.Call, p machine.Pins) (machine.Signal, error) {
		return machine.Signal{Bit: eval(p), Worker: id}, nil
	}))
}

func register(node *relay.Node) (machine.Dispatch, error) {
	flows := make(map[string]relay.WorkflowClient[[]machine.Pins, []machine.Signal])

	for _, kind := range machine.Kinds() {
		flow := relay.Pipe[[]machine.Pins, []machine.Signal]("bits-" + strings.ToLower(kind)).
			Each(operation(kind)).
			MustBuild()
		client, err := relay.Register(node, flow)
		if err != nil {
			return nil, err
		}

		flows[kind] = client.ForTenant("demo")
	}

	return func(ctx context.Context, kind, key string, input []machine.Pins) ([]machine.Signal, string, bool, error) {
		// Relay calls prepare only when accepting a new key. An existing
		// workflow can still be in flight after the browser disconnects.
		reopened := true
		run, err := flows[kind].WithKey(key).WithInput(input).SubmitAtomic(ctx, func(relay.Transaction) error {
			reopened = false

			return nil
		})
		if err != nil {
			return nil, "", false, fmt.Errorf("%s submit: %w", kind, err)
		}

		output, err := run.Wait(ctx)

		return output, run.ID, reopened, err
	}, nil
}
