package machine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"
)

// A wire is an address, never a bit value. Only 0 and 1 are tied to rails.
type (
	wire int
	word []wire // least significant wire first
)

type cell struct {
	a, b, sel wire
	depth     int
	bit       bool
}

type circuit struct {
	cells  []cell
	layers []map[string][]wire
}

func newCircuit() *circuit {
	return &circuit{cells: []cell{{}, {bit: true}}}
}

func (c *circuit) gate(kind string, a, b, sel wire) wire {
	depth := 1 + max(c.cells[a].depth, c.cells[b].depth, c.cells[sel].depth)

	if depth > len(c.layers) {
		c.layers = append(c.layers, make(map[string][]wire))
	}

	id := wire(len(c.cells))
	c.cells = append(c.cells, cell{a: a, b: b, sel: sel, depth: depth})
	layer := c.layers[depth-1]
	layer[kind] = append(layer[kind], id)

	return id
}

func constant(n int, value uint64) word {
	w := make(word, n)

	for i := range w {
		w[i] = wire((value >> i) & 1)
	}

	return w
}

func (c *circuit) value(w word) uint64 {
	var v uint64

	for i, id := range w {
		if c.cells[id].bit {
			v |= 1 << i
		}
	}

	return v
}

func (c *circuit) binary(kind string, a, b wire) wire { return c.gate(kind, a, b, 0) }
func (c *circuit) not(a wire) wire                    { return c.binary("NOT", a, 0) }
func (c *circuit) mux(s, a, b wire) wire              { return c.gate("MUX", a, b, s) }

func (c *circuit) bus(kind string, a, b word, sel wire) word {
	w := make(word, len(a))

	for i := range w {
		w[i] = c.gate(kind, a[i], b[i], sel)
	}

	return w
}

func (c *circuit) shift(a word, right wire) word {
	w := make(word, len(a))

	for i := range w {
		var leftBit, rightBit wire

		if i > 0 {
			leftBit = a[i-1]
		}

		if i+1 < len(a) {
			rightBit = a[i+1]
		}

		w[i] = c.gate("SHIFT", leftBit, rightBit, right)
	}

	return w
}

func (c *circuit) reduce(kind string, w word) wire {
	for len(w) > 1 {
		next := make(word, 0, (len(w)+1)/2)

		for len(w) > 1 {
			next = append(next, c.binary(kind, w[0], w[1]))
			w = w[2:]
		}

		w = append(next, w...)
	}

	return w[0]
}

type batch struct {
	ElapsedMicros int64
	Gate          string
	Run           string
	Reopened      bool
	SampleWorker  string
	Workers       map[string]int
	Pins          Pins
	Bit           bool
}

type Event struct {
	ElapsedMicros int64 `json:",omitempty"`
	Type          string
	Instruction   string            `json:",omitempty"`
	Depth, Layers int               `json:",omitempty"`
	Batches       []batch           `json:",omitempty"`
	Values        map[string]string `json:",omitempty"`
	Result        string            `json:",omitempty"`
	Count         int
}

type machine struct {
	ctx  context.Context
	key  string
	send Dispatch

	emit func(Event) error

	tick, count int
}

// All inputs at one depth are ready together. Run disjoint batches
// concurrently and publish the layer only after every output has arrived.
func (m *machine) clock(c *circuit, label string) error {
	m.tick++

	if m.count+len(c.cells)-2 > 150000 {
		return fmt.Errorf("program exceeds 150000 gates")
	}

	for depth, layer := range c.layers {
		if err := m.ctx.Err(); err != nil {
			return err
		}

		type group struct {
			kind string
			ids  []wire
		}
		var groups []group

		for _, kind := range slices.Sorted(maps.Keys(layer)) {
			for ids := range slices.Chunk(layer[kind], 256) {
				groups = append(groups, group{kind, ids})
			}
		}

		results := make([]batch, len(groups))
		errs := make([]error, len(groups))
		var wg sync.WaitGroup

		for i, g := range groups {
			wg.Go(func() { results[i], errs[i] = m.evaluate(c, g.kind, g.ids) })
		}

		wg.Wait()

		if err := errors.Join(errs...); err != nil {
			return err
		}

		for _, g := range groups {
			m.count += len(g.ids)
		}

		if err := m.emit(Event{
			Type: "layer", Instruction: label, Depth: depth + 1, Layers: len(c.layers),
			Batches: results, Count: m.count,
		}); err != nil {
			return err
		}
	}

	return nil
}

func (m *machine) evaluate(c *circuit, kind string, ids []wire) (batch, error) {
	input := make([]Pins, len(ids))

	for j, id := range ids {
		g := c.cells[id]
		input[j] = Pins{c.cells[g.a].bit, c.cells[g.b].bit, c.cells[g.sel].bit}
	}

	// The first wire uniquely identifies the batch inside this circuit.
	key := fmt.Sprintf("%s/%d/%d", m.key, m.tick, ids[0])
	start := time.Now()
	out, run, reopened, err := m.send(m.ctx, kind, key, input)
	if err != nil {
		return batch{}, err
	}

	if len(out) != len(ids) {
		return batch{}, fmt.Errorf("wrong %s result size", kind)
	}

	b := batch{
		ElapsedMicros: time.Since(start).Microseconds(),
		Gate:          kind, Run: run, Reopened: reopened, Workers: map[string]int{},
		Pins: input[0], Bit: out[0].Bit, SampleWorker: out[0].Worker,
	}

	for j, id := range ids {
		c.cells[id].bit = out[j].Bit
		b.Workers[out[j].Worker]++
	}

	return b, nil
}
