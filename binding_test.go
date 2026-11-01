package relay

import (
	"encoding/json"
	"errors"
	"fmt"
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

			if _, err := NewNode(cfg).Service(service).Build(); err == nil {
				t.Fatal("accepted invalid handlers")
			}
		})
	}
}

func TestNewOperationSharedContract(t *testing.T) {
	contract := NewOperation[int, int]("math", "calculate").Version("v2").ReadOnly()
	flow := Pipe[int, int]("calculate").Then(contract).MustBuild()

	for _, value := range []int{5, 12} {
		t.Run(fmt.Sprint(value), func(t *testing.T) {
			t.Parallel()
			worker := NewService("math")
			local := contract.On(worker).BindFunc(func(int) int { return value })
			node := newCluster(t, []Definition{flow}, worker).nodes[0]
			local.Version("v3")

			if contract.definition().Version != "v2" || len(worker.Bindings) != 1 {
				t.Fatal("worker setup changed the shared contract")
			}

			got, err := node.bindings["math/calculate@v2"].execute(Call{}, json.RawMessage("0"))

			if err != nil || string(got) != fmt.Sprint(value) {
				t.Fatalf("worker returned %s, %v", got, err)
			}

			if _, err := NewNode(node.cfg).Service(NewService("math")).Build(); err == nil {
				t.Fatal("accepted a missing local handler")
			}
		})
	}
}

func TestLocalBindingReturnsOperation(t *testing.T) {
	service := NewService("storage")
	lookup := NewOperation[int, int](service, "lookup").BindFunc(func(n int) int { return n }).ReadOnly()
	save := NewOperation[int, int](service, "save").
		BindAtomic(func(_ Transaction, n int) (int, error) { return n, nil }).
		Version("v2")

	flow := Pipe[int, int]("store").Then(lookup).Then(save).MustBuild()
	nodes := flow.Definition().Nodes

	if !nodes[0].Operation.ReadOnly || !nodes[1].Operation.Atomic || nodes[1].ID != "storage/save@v2#1" {
		t.Fatalf("unexpected operations: %v", nodes)
	}

	if len(service.Bindings) != 2 {
		t.Fatal("each handler must be registered exactly once")
	}

	newCluster(t, []Definition{flow}, service)
}

func TestSharedContractHasNoImplicitWorker(t *testing.T) {
	contract := NewOperation[int, int]("math", "calculate")
	readOnly := contract.ReadOnly()

	if contract.definition().ReadOnly || !readOnly.definition().ReadOnly {
		t.Fatal("configuring a shared operation changed its source")
	}

	missing := contract.BindFunc(func(n int) int { return n })

	if _, err := Pipe[int, int]("test").Then(missing).Build(); !errors.Is(err, ErrInvalidPlan) {
		t.Fatalf("bound a handler without a worker: %v", err)
	}
}

func TestBindFuncMatchesInferredFunction(t *testing.T) {
	square := func(n int) int { return n * n }
	inferred := NewOperation(NewService("math"), "square", Func(square)).ReadOnly()
	service := NewService("math")
	bound := NewOperation[int, int](service, "square").BindFunc(square).ReadOnly()

	if bound.definition() != inferred.definition() || len(service.Bindings) != 1 {
		t.Fatal("BindFunc changed the operation or registered the handler twice")
	}

	service = NewService("math")
	NewOperation[int, int](service, "square").BindFunc(nil)
	cfg := newCluster(t, nil, NewService("math")).nodes[0].cfg

	if _, err := NewNode(cfg).Service(service).Build(); err == nil {
		t.Fatal("BindFunc accepted a nil handler")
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
	missing := NewOperation((*Service)(nil), "missing", Func(func(n int) int { return n })).ReadOnly()
	reversible := NewOperation[int, int]("math", "square").Reversible().ReadOnly()

	for _, op := range []Operation[int, int]{missing, reversible} {
		if _, err := Pipe[int, int]("test").Then(op).Build(); !errors.Is(err, ErrInvalidPlan) {
			t.Fatalf("expected invalid plan, got %v", err)
		}
	}
}

func TestInvalidOperationBindings(t *testing.T) {
	cfg := newCluster(t, nil, NewService("storage")).nodes[0].cfg
	fn := Func(func(n int) int { return n })

	for name, setup := range map[string]func(*Service){
		"nil handler":         func(s *Service) { NewOperation[int, int](s, "lookup").Bind(nil) },
		"nil atomic handler":  func(s *Service) { NewOperation[int, int](s, "save").BindAtomic(nil) },
		"wrong service":       func(s *Service) { NewOperation[int, int]("other", "save").On(s).Bind(fn) },
		"missing transaction": func(s *Service) { NewOperation[int, int]("storage", "save").Atomic().On(s).Bind(fn) },
		"unexpected transaction": func(s *Service) {
			NewOperation[int, int]("storage", "lookup").On(s).BindAtomic(func(_ Transaction, v int) (int, error) {
				return v, nil
			})
		},
		"duplicate": func(s *Service) { NewOperation[int, int](s, "lookup").Bind(fn).Bind(fn) },
	} {
		t.Run(name, func(t *testing.T) {
			service := NewService("storage")
			setup(service)

			if _, err := NewNode(cfg).Service(service).Build(); err == nil {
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
	atomic := NewOperation[bindingValue, bindingValue](service, "atomic").
		BindAtomic(func(_ Transaction, v bindingValue) (bindingValue, error) { return handle(v) })

	for name, invoke := range map[string]func(json.RawMessage) (json.RawMessage, error){
		"plain":  func(raw json.RawMessage) (json.RawMessage, error) { return plain.bound.execute(Call{}, raw) },
		"atomic": func(raw json.RawMessage) (json.RawMessage, error) { return atomic.bound.atomic(Transaction{}, raw) },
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
