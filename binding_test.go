package relay

import (
	"encoding/json"
	"errors"
	"testing"
)

type bindingValue int

func (v bindingValue) Validate() error {
	if v < 0 {
		return errors.New("negative")
	}

	return nil
}

func TestNewOperation(t *testing.T) {
	service := NewService("math")
	square := NewOperation(service, "square", func(n int) int { return n * n })
	want := Op[int, int]("math", "square", "v1").definition()

	if square.definition() != want || len(service.Bindings) != 1 || *service.Bindings[0].spec != want {
		t.Fatalf("unexpected declaration or binding: %+v", square.definition())
	}

	result, err := service.Bindings[0].execute(Call{}, json.RawMessage("5"))

	if err != nil || string(result) != "25" {
		t.Fatalf("square: %s, %v", result, err)
	}

	NewOperation[int, int](service, "missing", nil).ReadOnly()

	if service.Bindings[1].invalid == "" {
		t.Fatal("nil handler accepted")
	}
}

func TestReadOnlyChangesOnlyFutureWorkflowsAndNodes(t *testing.T) {
	service := NewService("math")
	square := NewOperation(service, "square", func(n int) int { return n * n })
	plain := Pipe[int, int]("square").Then(square).MustBuild()
	first := newCluster(t, []Definition{plain}, service).nodes[0]

	read := Pipe[int, int]("square").Then(square.ReadOnly()).MustBuild()
	second := newCluster(t, []Definition{read}, service).nodes[0]

	const key = "math/square@v1"

	if plain.Definition().Nodes[0].Operation.ReadOnly || first.bindings[key].spec.ReadOnly {
		t.Fatal("the existing workflow or worker changed after setup")
	}

	if !read.Definition().Nodes[0].Operation.ReadOnly || !second.bindings[key].spec.ReadOnly {
		t.Fatal("the workflow and its binding must both be read-only")
	}
}

func TestReadOnlyRejectsInvalidDeclarations(t *testing.T) {
	missing := NewOperation(nil, "missing", func(n int) int { return n }).ReadOnly()
	reversible := Op[int, int]("math", "square", "v1", Reversible()).ReadOnly()

	for _, op := range []Operation[int, int]{missing, reversible} {
		if _, err := Pipe[int, int]("test").Then(op).Build(); !errors.Is(err, ErrInvalidPlan) {
			t.Fatalf("expected invalid plan, got %v", err)
		}
	}
}

func TestBindingValidation(t *testing.T) {
	failed := errors.New("handler failed")
	handle := func(v bindingValue) (bindingValue, error) {
		if v == 0 {
			return 0, failed
		}

		return v - 2, nil
	}

	plain := Bind(Op[bindingValue, bindingValue]("svc", "plain", "v1"),
		func(_ Call, v bindingValue) (bindingValue, error) { return handle(v) })
	atomic := BindAtomic(Op[bindingValue, bindingValue]("svc", "atomic", "v1", Atomic()),
		func(_ Transaction, v bindingValue) (bindingValue, error) { return handle(v) })

	for name, invoke := range map[string]func(json.RawMessage) (json.RawMessage, error){
		"plain":  func(raw json.RawMessage) (json.RawMessage, error) { return plain.execute(Call{}, raw) },
		"atomic": func(raw json.RawMessage) (json.RawMessage, error) { return atomic.atomic(Transaction{}, raw) },
	} {
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct {
				raw  string
				kind ErrorKind
				code string
			}{
				{"{", Rejected, "invalid_input"},
				{"-1", Rejected, "invalid_input"},
				{"1", NeedsAttention, "invalid_output"},
			} {
				out, err := invoke(json.RawMessage(tc.raw))
				var f *Failure

				if out != nil || !errors.As(err, &f) || f.Kind != tc.kind || f.Code != tc.code {
					t.Fatalf("input=%s output=%s err=%v", tc.raw, out, err)
				}
			}

			if _, err := invoke(json.RawMessage("0")); !errors.Is(err, failed) {
				t.Fatalf("lost error: %v", err)
			}

			if out, err := invoke(json.RawMessage("5")); err != nil || string(out) != "3" {
				t.Fatalf("output=%s err=%v", out, err)
			}
		})
	}
}
