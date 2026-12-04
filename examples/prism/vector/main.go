package main

import (
	"log"
	"os"
	"strconv"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/nested"
)

type vectors struct {
	name   string
	scalar nested.Child[[]prism.Expression, []prism.Number]
}

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	v := vectors{name: name}
	service := relay.NewService("vector")
	prism.Dot.On(service).Bind(v.operation("dot"))
	prism.Scale.On(service).Bind(v.operation("scale"))
	prism.Subtract.On(service).Bind(v.operation("subtract"))
	plan := relay.Pipe[[]prism.Expression, []prism.Number]("arithmetic").Each(prism.Calculate).MustBuild()

	if err := v.scalar.Serve(service, 8, plan); err != nil {
		log.Fatal(err)
	}
}

func (v *vectors) operation(name string) func(relay.Call, prism.Reflection) (prism.Reflection, error) {
	return func(call relay.Call, r prism.Reflection) (prism.Reflection, error) {
		stage := prism.Stage{Name: name, Worker: v.name}
		eval := func(expr []prism.Expression) ([]prism.Number, error) {
			key := "batch-" + strconv.Itoa(len(stage.Batches))
			results, id, err := v.scalar.Run(call, key, expr)
			stage.Batches = append(stage.Batches, prism.Batch{Run: id, Results: results})

			return results, err
		}
		axes := make([]prism.Expression, 3)

		for i := range axes {
			switch name {
			case "dot":
				axes[i] = prism.Expression{A: r.Incident[i], Op: "*", B: r.Normal[i]}
			case "scale":
				axes[i] = prism.Expression{A: r.Normal[i], Op: "*", B: r.Factor}
			case "subtract":
				axes[i] = prism.Expression{A: r.Incident[i], Op: "-", B: r.Out[i]}
			}
		}

		terms, err := eval(axes)
		if err != nil {
			return r, err
		}

		if name == "dot" {
			// Reduce the three products in a fixed order, then double the sum.
			r.Factor = terms[0].Value

			for _, term := range []prism.Expression{{Op: "+", B: terms[1].Value}, {Op: "+", B: terms[2].Value}, {Op: "*", B: 2}} {
				term.A = r.Factor
				value, err := eval([]prism.Expression{term})
				if err != nil {
					return r, err
				}

				r.Factor = value[0].Value
			}
		} else {
			for i, t := range terms {
				r.Out[i] = t.Value
			}
		}
		r.Stages = append(r.Stages, stage)

		return r, nil
	}
}
