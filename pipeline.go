package relay

// Pipeline connects typed steps in a linear workflow. Each step declares a
// dependency on the preceding result. Handlers run only on a worker.
type Pipeline[I, O any] func(Ref[I]) Ref[O]

// Call adds one invocation of the operation to the input's plan.
func (op Operation[I, O]) Call(input Ref[I]) Ref[O] {
	return CallTask(input.builder, op, input)
}

// Each applies the operation to each item and preserves input order.
func (op Operation[I, O]) Each(input Ref[[]I]) Ref[[]O] {
	return Each(input.builder, op, input)
}

// Pipe connects two steps with a shared intermediate type. Either step can
// itself be a pipeline.
func Pipe[I, M, O any](first Pipeline[I, M], next Pipeline[M, O]) Pipeline[I, O] {
	if first == nil || next == nil {
		return nil
	}

	return func(input Ref[I]) Ref[O] {
		return next(first(input))
	}
}

// Build validates the pipeline and uses the last step as the workflow result.
func (p Pipeline[I, O]) Build(name, version string) (Workflow[I, O], error) {
	return Define(name, version, p.plan)
}

// MustBuild is for static declarations. It panics on an invalid pipeline.
func (p Pipeline[I, O]) MustBuild(name, version string) Workflow[I, O] {
	return MustDefine(name, version, p.plan)
}

func (p Pipeline[I, O]) plan(b *Builder, input Ref[I]) Plan[O] {
	if p == nil {
		b.bad("nil pipeline step")

		return Plan[O]{}
	}

	return Plan[O]{Result: p(input)}
}
