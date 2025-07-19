package relay

import (
	"errors"
	"testing"
)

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
