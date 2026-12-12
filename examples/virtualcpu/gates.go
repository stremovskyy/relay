package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/chaos"
)

// One Each item computes one output bit. No worker receives an opcode or a word.
type (
	pins   struct{ A, B, Select bool }
	signal struct {
		Bit    bool
		Worker string
	}
)

var gates = map[string]func(pins) bool{
	"AND":   func(p pins) bool { return p.A && p.B },
	"OR":    func(p pins) bool { return p.A || p.B },
	"XOR":   func(p pins) bool { return p.A != p.B },
	"NOT":   func(p pins) bool { return !p.A },
	"NAND":  func(p pins) bool { return !(p.A && p.B) },
	"NOR":   func(p pins) bool { return !(p.A || p.B) },
	"XNOR":  func(p pins) bool { return p.A == p.B },
	"MUX":   selectPin,
	"SHIFT": selectPin, // A and B are adjacent bits. Select is direction.
	"REG":   selectPin, // A is Q(t), B is D. Select is write enable.
}

func selectPin(p pins) bool {
	if p.Select {
		return p.B
	}

	return p.A
}

func operation(kind string) relay.Operation[pins, signal] {
	return relay.NewOperation[pins, signal](strings.ToLower(kind), "bit").ReadOnly()
}

func bind(service *relay.Service, kind, id string) {
	eval := gates[kind]
	operation(kind).On(service).Bind(chaos.Wrap(func(_ relay.Call, p pins) (signal, error) {
		return signal{Bit: eval(p), Worker: id}, nil
	}))
}

type dispatch func(context.Context, string, string, []pins) ([]signal, string, bool, error)

func register(node *relay.Node) (dispatch, error) {
	flows := make(map[string]relay.WorkflowClient[[]pins, []signal])

	for kind := range gates {
		flow := relay.Pipe[[]pins, []signal]("bits-" + strings.ToLower(kind)).
			Each(operation(kind)).
			MustBuild()
		client, err := relay.Register(node, flow)
		if err != nil {
			return nil, err
		}

		flows[kind] = client.ForTenant("demo")
	}

	return func(ctx context.Context, kind, key string, input []pins) ([]signal, string, bool, error) {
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
