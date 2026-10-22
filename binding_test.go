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

func TestPureBindsReadOnlyOperation(t *testing.T) {
	service := NewService("math")
	square := Pure(&service, "square", "v1", func(n int) int { return n * n })
	want := Op[int, int]("math", "square", "v1", ReadOnly())

	if square.spec != want.spec || len(service.Bindings) != 1 || service.Bindings[0].spec != want.spec {
		t.Fatalf("unexpected declaration or binding: %+v", square.spec)
	}

	result, err := service.Bindings[0].execute(Call{}, json.RawMessage("5"))

	if err != nil || string(result) != "25" {
		t.Fatalf("square: %s, %v", result, err)
	}

	Pure[int, int](&service, "missing", "v1", nil)

	if service.Bindings[1].invalid == "" {
		t.Fatal("nil pure handler accepted")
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
