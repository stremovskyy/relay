// Package machine evaluates virtual circuits with a caller-supplied gate dispatcher.
package machine

import (
	"context"
	"maps"
	"slices"
)

// Each gate consumes up to three Pins and produces one bit.
type (
	Pins   struct{ A, B, Select bool }
	Signal struct {
		Bit    bool
		Worker string
	}
)

var gates = map[string]func(Pins) bool{
	"AND":   func(p Pins) bool { return p.A && p.B },
	"OR":    func(p Pins) bool { return p.A || p.B },
	"XOR":   func(p Pins) bool { return p.A != p.B },
	"NOT":   func(p Pins) bool { return !p.A },
	"NAND":  func(p Pins) bool { return !(p.A && p.B) },
	"NOR":   func(p Pins) bool { return !(p.A || p.B) },
	"XNOR":  func(p Pins) bool { return p.A == p.B },
	"MUX":   selectPin,
	"SHIFT": selectPin, // A and B are adjacent bits. Select is direction.
	"REG":   selectPin, // A is Q(t), B is D. Select is write enable.
}

func selectPin(p Pins) bool {
	if p.Select {
		return p.B
	}

	return p.A
}

// Gate returns the Boolean function for a gate kind, or nil for an unknown gate.
func Gate(kind string) func(Pins) bool { return gates[kind] }

func Kinds() []string { return slices.Sorted(maps.Keys(gates)) }

// Dispatch evaluates independent gates of one kind in input order.
type Dispatch func(context.Context, string, string, []Pins) ([]Signal, string, bool, error)
