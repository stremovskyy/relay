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
	square := NewOperation(service, "square", Func(func(n int) int { return n * n }))
	want := NewOperation[int, int](service, "square").definition()

	if square.definition() != want || len(service.Bindings) != 1 || *service.Bindings[0].spec != want {
		t.Fatalf("unexpected declaration or binding: %+v", square.definition())
	}

	result, err := service.Bindings[0].execute(Call{}, json.RawMessage("5"))

	if err != nil || string(result) != "25" {
		t.Fatalf("square: %s, %v", result, err)
	}
}

func TestNewOperationRejectsInvalidHandlers(t *testing.T) {
	cfg := newCluster(t, nil, NewService("math")).nodes[0].cfg
	square := Func(func(n int) int { return n * n })

	for name, handlers := range map[string][]func(Call, int) (int, error){
		"nil":       {nil},
		"nil func":  {Func[int, int](nil)},
		"duplicate": {square, square},
	} {
		t.Run(name, func(t *testing.T) {
			service := NewService("math")
			NewOperation(service, "square", handlers...).ReadOnly()

			if _, err := NewNode(cfg, service); err == nil {
				t.Fatal("accepted invalid handlers")
			}
		})
	}
}

func TestNewOperationSharedContract(t *testing.T) {
	service := NewService("math")
	square := NewOperation[int, int](service, "square").Version("v2").ReadOnly()
	flow := Pipe[int, int]("squares").Then(square).MustBuild()
	worker := NewService("math", square.Bind(Func(func(n int) int { return n * n })))
	node := newCluster(t, []Definition{flow}, worker).nodes[0]

	if len(service.Bindings) != 0 || node.bindings["math/square@v2"] == nil {
		t.Fatal("only the worker should register the implementation")
	}

	if _, err := NewNode(node.cfg, service); err == nil {
		t.Fatal("accepted a missing local handler")
	}
}

func TestReadOnlyChangesOnlyFutureWorkflowsAndNodes(t *testing.T) {
	service := NewService("math")
	square := NewOperation(service, "square", Func(func(n int) int { return n * n }))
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
	missing := NewOperation(nil, "missing", Func(func(n int) int { return n })).ReadOnly()
	reversible := NewOperation[int, int](NewService("math"), "square").Reversible().ReadOnly()

	for _, op := range []Operation[int, int]{missing, reversible} {
		if _, err := Pipe[int, int]("test").Then(op).Build(); !errors.Is(err, ErrInvalidPlan) {
			t.Fatalf("expected invalid plan, got %v", err)
		}
	}
}

func TestBindingMustMatchDeclaredMode(t *testing.T) {
	service := NewService("storage")
	cfg := newCluster(t, nil, service).nodes[0].cfg
	lookup := NewOperation[int, int](service, "lookup")
	save := NewOperation[int, int](service, "save").Atomic()

	for name, binding := range map[string]Binding{
		"nil handler":         lookup.Bind(nil),
		"nil atomic handler":  save.BindAtomic(nil),
		"unexpected atomic":   lookup.BindAtomic(func(_ Transaction, v int) (int, error) { return v, nil }),
		"missing transaction": save.Bind(Func(func(v int) int { return v })),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := NewNode(cfg, NewService("storage", binding)); err == nil {
				t.Fatal("accepted invalid binding")
			}
		})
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

	service := NewService("svc")
	plain := NewOperation[bindingValue, bindingValue](service, "plain").
		Bind(func(_ Call, v bindingValue) (bindingValue, error) { return handle(v) })
	atomic := NewOperation[bindingValue, bindingValue](service, "atomic").Atomic().
		BindAtomic(func(_ Transaction, v bindingValue) (bindingValue, error) { return handle(v) })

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
