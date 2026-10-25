package relay

import "reflect"

// Step is an operation accepted by a linear pipeline.
type Step interface {
	stepTypes() (OperationSpec, reflect.Type, reflect.Type)
}

func (op Operation[I, O]) stepTypes() (OperationSpec, reflect.Type, reflect.Type) {
	return op.definition(), reflect.TypeFor[I](), reflect.TypeFor[O]()
}

type pipelineStep struct {
	op   Step
	each bool
}

// Pipeline builds a sequence of operations with typed input and output.
type Pipeline[I, O any] struct {
	name, version string
	steps         []pipelineStep
}

// Pipe starts a v1 linear workflow. Add at least one step with Then or Each.
func Pipe[I, O any](name string) *Pipeline[I, O] {
	return &Pipeline[I, O]{name: name, version: defaultContractVersion}
}

// Version sets the workflow version independently of its operations.
func (p *Pipeline[I, O]) Version(version string) *Pipeline[I, O] {
	p.version = version

	return p
}

// Then appends one call using the entire preceding result.
func (p *Pipeline[I, O]) Then(op Step) *Pipeline[I, O] {
	p.steps = append(p.steps, pipelineStep{op: op})

	return p
}

// Each appends one call per slice item and preserves input order.
func (p *Pipeline[I, O]) Each(op Step) *Pipeline[I, O] {
	p.steps = append(p.steps, pipelineStep{op: op, each: true})

	return p
}

// Build validates the connections and returns an independent workflow.
func (p *Pipeline[I, O]) Build() (Workflow[I, O], error) {
	return Define(p.name, p.version, p.plan)
}

// MustBuild panics if Build would return an error.
func (p *Pipeline[I, O]) MustBuild() Workflow[I, O] {
	return MustDefine(p.name, p.version, p.plan)
}

func (p *Pipeline[I, O]) plan(b *Builder, input Ref[I]) Plan[O] {
	if len(p.steps) == 0 {
		b.bad("pipeline requires at least one step")

		return Plan[O]{}
	}

	value := input.expr
	current := reflect.TypeFor[I]()
	b.nodes = make([]NodeSpec, 0, len(p.steps))

	for i, step := range p.steps {
		if nilLike(step.op) {
			b.bad("step %d: nil operation", i+1)

			return Plan[O]{}
		}

		spec, in, out := step.op.stepTypes()

		if step.each {
			in, out = reflect.SliceOf(in), reflect.SliceOf(out)
		}

		if current != in {
			b.bad("step %d (%s): expected %v, got %v", i+1, spec.Key(), in, current)

			return Plan[O]{}
		}

		value = b.addNode(spec, value, step.each)
		current = out
	}

	if current != reflect.TypeFor[O]() {
		b.bad("pipeline result: expected %v, got %v", reflect.TypeFor[O](), current)
	}

	return Plan[O]{Result: Ref[O]{b, value}}
}
