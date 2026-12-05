// Package algebra runs the same equations at each distribution level.
package algebra

import (
	"math"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
)

type Evaluate func([]prism.Columns) ([]prism.Values, string, error)

// Local handles a whole packet on the mirror worker.
func Local(p *prism.Packet) {
	for i, lane := range p.Lanes {
		d, n := lane.Incident, lane.Normal
		factor := d[0]*n[0] + d[1]*n[1] + d[2]*n[2]
		if p.Unit {
			factor = math.Sqrt(factor)
		} else {
			factor *= 2
		}
		p.Lanes[i].Factor = factor

		for j := range d {
			if p.Unit {
				p.Lanes[i].Out[j] = d[j] / factor
			} else {
				p.Lanes[i].Out[j] = d[j] - factor*n[j]
			}
		}
	}
}

// Step executes a vector stage. Only scalar mode crosses a service boundary
// for the arithmetic. Values stay in lane order through every fan-in.
func Step(p *prism.Packet, name, worker string, remote Evaluate) error {
	if !p.Valid() {
		return relay.Reject("invalid_packet")
	}

	p.VectorCalls++
	stage := prism.Stage{Name: name, Worker: worker}
	eval := func(columns ...prism.Columns) ([][]float64, error) {
		values := make([]prism.Values, len(columns))
		var run string
		var err error
		if p.Level == prism.Scalar {
			values, run, err = remote(columns)
			if err != nil {
				return nil, err
			}
		} else {
			for i, c := range columns {
				values[i], err = prism.CalculateColumn(c)
				if err != nil {
					return nil, err
				}
			}
		}

		if len(values) != len(columns) {
			return nil, relay.Reject("missing_columns")
		}

		batch := prism.Batch{Run: run}
		out := make([][]float64, len(values))

		for i, v := range values {
			if len(v.Data) != len(p.Lanes) {
				return nil, relay.Reject("missing_lanes")
			}

			out[i] = v.Data

			if p.Level == prism.Scalar {
				p.ScalarCalls++
				p.Scalars += int64(len(v.Data))
			}

			if k := p.Inspect; k >= 0 && run != "" {
				c := columns[i]
				n := prism.Number{A: c.A[k], Op: c.Op, Value: v.Data[k], Worker: v.Worker}

				if len(c.B) > 0 {
					n.B = c.B[k]
				}

				batch.Results = append(batch.Results, n)
			}
		}

		if len(batch.Results) > 0 {
			stage.Batches = append(stage.Batches, batch)
		}

		return out, nil
	}
	// Each axis becomes one column. A packet of 1 or 256 rays uses the same graph.
	column := func(axis int, field func(prism.Lane) prism.XYZ) []float64 {
		a := make([]float64, len(p.Lanes))

		for i, l := range p.Lanes {
			a[i] = field(l)[axis]
		}

		return a
	}
	incident := func(l prism.Lane) prism.XYZ { return l.Incident }
	normal := func(l prism.Lane) prism.XYZ { return l.Normal }
	factors := make([]float64, len(p.Lanes))

	for i, l := range p.Lanes {
		factors[i] = l.Factor
	}

	var axes [3]prism.Columns

	switch name {
	case "dot":
		for j := range axes {
			axes[j] = prism.Columns{Op: "*", A: column(j, incident), B: column(j, normal)}
		}

		terms, err := eval(axes[:]...)
		if err != nil {
			return err
		}

		sum, err := eval(prism.Columns{Op: "+", A: terms[0], B: terms[1]})
		if err != nil {
			return err
		}

		sum, err = eval(prism.Columns{Op: "+", A: sum[0], B: terms[2]})
		if err != nil {
			return err
		}

		factors = sum[0]

	case "factor":
		factor := prism.Columns{Op: "sqrt", A: factors}

		if !p.Unit {
			factor.Op = "*"
			factor.B = make([]float64, len(p.Lanes))

			for i := range factor.B {
				factor.B[i] = 2
			}
		}

		value, err := eval(factor)
		if err != nil {
			return err
		}

		factors = value[0]

	case "apply":
		for j := range axes {
			if p.Unit {
				axes[j] = prism.Columns{Op: "/", A: column(j, incident), B: factors}
			} else {
				axes[j] = prism.Columns{Op: "*", A: column(j, normal), B: factors}
			}
		}

		result, err := eval(axes[:]...)
		if err != nil {
			return err
		}

		if !p.Unit {
			for j := range axes {
				axes[j] = prism.Columns{Op: "-", A: column(j, incident), B: result[j]}
			}

			result, err = eval(axes[:]...)
			if err != nil {
				return err
			}
		}

		for i := range p.Lanes {
			p.Lanes[i].Out = prism.XYZ{result[0][i], result[1][i], result[2][i]}
		}

	default:
		return relay.Reject("invalid_stage")
	}

	for i, f := range factors {
		p.Lanes[i].Factor = f
	}

	if p.Inspect >= 0 {
		p.Stages = append(p.Stages, stage)
	}

	return nil
}
