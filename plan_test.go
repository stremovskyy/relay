package relay

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestPipeMatchesExplicitPlan(t *testing.T) {
	math := NewService("math")
	square := NewOperation[int, int](math, "square").ReadOnly()
	sum := NewOperation[[]int, int](math, "sum").ReadOnly()
	explicit := MustDefine("sum-of-squares", "v1", func(b *Builder, numbers Ref[[]int]) Plan[int] {
		squares := Each(b, square, numbers)

		return Plan[int]{Result: CallTask(b, sum, squares)}
	})

	flow := Pipe[[]int, int]("sum-of-squares").Each(square).Then(sum).MustBuild()

	if got, want := flow.Definition(), explicit.Definition(); !reflect.DeepEqual(got, want) {
		t.Fatalf("pipeline changed the manifest: got %+v, want %+v", got, want)
	}

	format := NewOperation[int, string](NewService("display"), "format").ReadOnly()
	display, err := Pipe[[]int, string]("display-total").Each(square).Then(sum).Then(format).Build()
	if err != nil {
		t.Fatal(err)
	}

	m := display.Definition()

	if m.OutputType != typeName[string]() || len(m.Nodes) != 3 || m.Nodes[2].Input.Node != flow.Definition().Result {
		t.Fatalf("unexpected extended pipeline: %+v", m)
	}
}

func TestPipeVersionsAreIndependent(t *testing.T) {
	service := NewService("math")
	square := NewOperation(service, "square", Func(func(n int) int { return n * n })).Version("v2").ReadOnly()
	double := NewOperation(service, "double", func(_ Call, n int) (int, error) { return 2 * n, nil }).ReadOnly()
	pipe := Pipe[int, int]("calculate").Then(square).Then(double)
	first := pipe.MustBuild().Definition()
	next := pipe.Version("v3").MustBuild().Definition()

	if first.Version != "v1" || next.Version != "v3" || first.Hash == next.Hash {
		t.Fatalf("unexpected workflow versions: %s, %s", first.Version, next.Version)
	}

	if first.Nodes[0].ID != "math/square@v2#1" || first.Result != "math/double@v1#1" ||
		!reflect.DeepEqual(first.Nodes, next.Nodes) {
		t.Fatalf("unexpected step identities: %v, %v", first.Nodes, next.Nodes)
	}

	if _, err := pipe.Version("").Build(); !errors.Is(err, ErrInvalidPlan) {
		t.Fatalf("expected invalid workflow version, got %v", err)
	}
}

func TestPipeSingleAndRepeatedSteps(t *testing.T) {
	step := NewOperation[int, int](NewService("math"), "add").ReadOnly()
	chain := Pipe[int, int]("repeat").Then(step)
	single := chain.MustBuild()

	const count = 128

	for i := 1; i < count; i++ {
		chain.Then(step)
	}

	m := chain.MustBuild().Definition()

	if len(single.Definition().Nodes) != 1 || len(m.Nodes) != count || m.Result != "math/add@v1#128" {
		t.Fatalf(
			"unexpected plans: single=%d, repeated=%d, result=%s",
			len(single.Definition().Nodes),
			len(m.Nodes),
			m.Result,
		)
	}

	if _, err := chain.Then(step).Build(); !errors.Is(err, ErrInvalidPlan) {
		t.Fatalf("expected the usual plan limit, got %v", err)
	}

	for i, node := range m.Nodes[1:] {
		if node.Input.Node != m.Nodes[i].ID || len(node.Dependencies) != 1 || node.Dependencies[0] != m.Nodes[i].ID {
			t.Fatalf("step %d disconnected: %+v", i+2, node)
		}
	}
}

func TestPipeRejectsInvalidSteps(t *testing.T) {
	worker := NewService("worker")
	op := NewOperation[int, int](worker, "work")
	text := NewOperation[string, int](worker, "parse")
	var missing *Operation[int, int]

	for _, tc := range []struct {
		pipe *Pipeline[int, int]
		want string
	}{
		{Pipe[int, int]("test"), "at least one step"},
		{Pipe[int, int]("test").Then(nil), "nil operation"},
		{Pipe[int, int]("test").Then(missing), "nil operation"},
		{Pipe[int, int]("test").Each(op), "expected []int"},
		{Pipe[int, int]("test").Then(op).Then(text), "step 2 (worker/parse@v1): expected string, got int"},
		{Pipe[int, int]("test").Then(NewOperation[int, string](NewService("x"), "y")), "pipeline result"},
		{Pipe[int, int]("test").Then(NewOperation[int, int](worker, "")), "invalid operation"},
	} {
		_, err := tc.pipe.Build()

		if !errors.Is(err, ErrInvalidPlan) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("expected invalid plan containing %q, got %v", tc.want, err)
		}
	}
}

func TestInvalidPlansAreRejectedBeforeExecution(t *testing.T) {
	op := NewOperation[int, int](NewService("worker"), "work")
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
	op := NewOperation[int, int](NewService("a"), "main")
	after := NewOperation[int, int](NewService("b"), "after")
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
	op := NewOperation[input, int](NewService("worker"), "object").ReadOnly()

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
	op := NewOperation[int, int](NewService("worker"), "nil-builder")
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
	op := NewOperation[Amount, int64](NewService("bank"), "record")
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
		changed := NewOperation[Amount, int64](NewService("bank"), "record")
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
