package relay

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestPipeMatchesExplicitPlan(t *testing.T) {
	square := Op[int, int]("math", "square", "v1", ReadOnly())
	sum := Op[[]int, int]("math", "sum", "v1", ReadOnly())
	explicit := MustDefine("sum-of-squares", "v1", func(b *Builder, numbers Ref[[]int]) Plan[int] {
		squares := Each(b, square, numbers)

		return Plan[int]{Result: CallTask(b, sum, squares)}
	})

	steps := Pipe(square.Each, sum.Call)
	flow := steps.MustBuild("sum-of-squares", "v1")

	if got, want := flow.Definition(), explicit.Definition(); !reflect.DeepEqual(got, want) {
		t.Fatalf("pipeline changed the manifest: got %+v, want %+v", got, want)
	}

	format := Op[int, string]("display", "format", "v1", ReadOnly())
	display, err := Pipe(steps, format.Call).Build("display-total", "v1")
	if err != nil {
		t.Fatal(err)
	}

	m := display.Definition()

	if m.OutputType != typeName[string]() || len(m.Nodes) != 3 || m.Nodes[2].Input.Node != flow.Definition().Result {
		t.Fatalf("unexpected extended pipeline: %+v", m)
	}
}

func TestPipeRejectsInvalidSteps(t *testing.T) {
	op := Op[int, int]("worker", "work", "v1")
	invalid := Op[int, int]("worker", "", "v1")
	var missing Pipeline[int, int]

	for _, steps := range []Pipeline[int, int]{
		Pipe(missing, op.Call),
		Pipe(op.Call, missing),
		Pipe(op.Call, invalid.Call),
	} {
		if _, err := steps.Build("invalid", "v1"); !errors.Is(err, ErrInvalidPlan) {
			t.Fatalf("expected invalid plan, got %v", err)
		}
	}
}

func TestInvalidPlansAreRejectedBeforeExecution(t *testing.T) {
	op := Op[int, int]("worker", "work", "v1")
	cases := map[string]func(*Builder, Ref[int]) Plan[int]{
		"empty": func(*Builder, Ref[int]) Plan[int] { return Plan[int]{} },
		"unused": func(b *Builder, in Ref[int]) Plan[int] {
			CallTask(b, op, in)

			return Plan[int]{Result: CallTask(b, op, in)}
		},
		"cross-plan": func(b *Builder, in Ref[int]) Plan[int] {
			foreign := &Builder{}

			return Plan[int]{Result: CallTask(b, op, Const(foreign, 1))}
		},
	}

	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Define("invalid", "v1", build)

			if !errors.Is(err, ErrInvalidPlan) {
				t.Fatal(err)
			}
		})
	}
}

func TestDefinitionIsImmutableAndHashStable(t *testing.T) {
	w := paymentWorkflow()
	a := w.Definition()
	a.Nodes[0].Operation.Name = "corrupted"
	b := w.Definition()

	if b.Nodes[0].Operation.Name == "corrupted" {
		t.Fatal("aliased manifest")
	}

	if paymentWorkflow().Definition().Hash != b.Hash {
		t.Fatal("unstable manifest")
	}
}

func TestAfterSuccessAlwaysDependsOnMainResult(t *testing.T) {
	op := Op[int, int]("a", "main", "v1")
	after := Op[int, int]("b", "after", "v1")
	w := MustDefine("after-gate", "v1", func(b *Builder, in Ref[int]) Plan[int] {
		main := CallTask(b, op, in)

		return Plan[int]{Result: main, AfterSuccess: []Action{CallTask(b, after, in)}}
	})
	m := w.Definition()

	if !contains(m.Nodes[1].Dependencies, m.Result) || !m.Nodes[1].After {
		t.Fatal("after effect not gated")
	}
}

func FuzzEnvelopeDecoder(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"body":{"protocol":1}}`))
	f.Add([]byte("garbage"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		n := &Node{cfg: Config{Namespace: "test", Service: "banker", MaxMessageBytes: 4096, UnsafeDevelopment: true}}
		_, _ = n.unpack(raw)
	})
}

func TestObjectRejectsWrongAndUnknownFieldTypes(t *testing.T) {
	type input struct {
		Name string `json:"name"`
	}
	op := Op[input, int]("worker", "object", "v1", ReadOnly())

	for _, scenario := range []string{"wrong-type", "unknown-field", "typed-nil"} {
		t.Run(scenario, func(t *testing.T) {
			_, err := Define("invalid-object", "v1", func(b *Builder, in Ref[int]) Plan[int] {
				fields := map[string]Action{"name": Const(b, "name")}

				switch scenario {
				case "wrong-type":
					fields["name"] = in
				case "unknown-field":
					fields["typo"] = in

				case "typed-nil":
					var ref *Ref[string]
					fields["name"] = ref
				}

				return Plan[int]{Result: CallTask(b, op, Object[input](b, fields))}
			})

			if !errors.Is(err, ErrInvalidPlan) {
				t.Fatalf("invalid object accepted: %v", err)
			}
		})
	}
}

func TestNilBuilderHelpersReturnInvalidReference(t *testing.T) {
	op := Op[int, int]("worker", "nil-builder", "v1")
	refs := []Action{Const[int](nil, 1), Object[struct{}](nil, nil), Each(nil, op, Ref[[]int]{})}

	for _, ref := range refs {
		b, _ := ref.relayAction()
		if b != nil {
			t.Fatal("nil builder fabricated a plan")
		}
	}
}

func TestPendingRunRejectsChangedUnderlyingType(t *testing.T) {
	ctx := context.Background()
	const original = 9007199254740993
	type Amount int64
	op := Op[Amount, int64]("bank", "record", "v1")
	w := MustDefine("record", "v1", func(b *Builder, in Ref[Amount]) Plan[int64] {
		return Plan[int64]{Result: CallTask(b, op, in)}
	})
	svc := NewService("bank", Bind(op, func(_ Call, in Amount) (int64, error) { return int64(in), nil }))
	c := newCluster(t, []Definition{w}, svc)
	n := c.nodes[0]
	r, err := w.On(n).ForTenant("tenant").Submit(ctx, "pending", original)
	if err != nil {
		t.Fatal(err)
	}

	// Both declarations have the same package path and reflected name.
	{
		type Amount float64
		changed := Op[Amount, int64]("bank", "record", "v1")
		next := MustDefine("record", "v1", func(b *Builder, in Ref[Amount]) Plan[int64] {
			return Plan[int64]{Result: CallTask(b, changed, in)}
		})

		if next.Definition().Hash == w.Definition().Hash {
			t.Fatal("underlying type change did not change the plan hash")
		}

		cfg := n.cfg
		cfg.Definitions = []Definition{next}
		replacement, err := NewNode(cfg, NewService("bank", Bind(changed, func(_ Call, in Amount) (int64, error) {
			t.Fatal("incompatible binding received a pending request")

			return int64(in), nil
		})))
		if err != nil {
			t.Fatal(err)
		}

		if err := replacement.Tick(ctx); err != nil {
			t.Fatal(err)
		}

		if s, err := r.Snapshot(ctx); err != nil || s.State.Terminal() || s.State == RequiresAttention {
			t.Fatalf("snapshot=%+v err=%v", s, err)
		}
	}

	c.pump(t, 2)

	if s, err := r.Snapshot(ctx); err != nil || s.State != Succeeded || string(s.Result) != "9007199254740993" {
		t.Fatalf("snapshot=%+v err=%v", s, err)
	}
}

func TestNamedArrayLengthChangesSchema(t *testing.T) {
	type Digest [16]byte
	original := typeName[Digest]()
	{
		type Digest [32]byte

		if original == typeName[Digest]() {
			t.Fatal("array length change did not change the schema")
		}
	}
}
