package relay

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
)

type Unit struct{}

type (
	Operation[I, O any] struct{ spec OperationSpec }
	OperationSpec       struct {
		Service    string `json:"service"`
		Name       string `json:"name"`
		Version    string `json:"version"`
		InputType  string `json:"input_type"`
		OutputType string `json:"output_type"`
		Reversible bool   `json:"reversible,omitempty"`
		ReadOnly   bool   `json:"read_only,omitempty"`
		Atomic     bool   `json:"atomic,omitempty"`
	}
)

func (s OperationSpec) Key() string { return s.Service + "/" + s.Name + "@" + s.Version }
func typeName[T any]() string {
	t := reflect.TypeFor[T]()
	var b strings.Builder
	describeType(&b, t, map[reflect.Type]bool{})

	return schemaName(t) + "#" + digest([]byte(b.String()))
}

func describeType(b *strings.Builder, t reflect.Type, seen map[reflect.Type]bool) {
	fmt.Fprintf(b, "%s:%s:%s;", t.PkgPath(), t.String(), t.Kind())

	if seen[t] {
		return
	}

	seen[t] = true

	if t.Kind() == reflect.Array {
		fmt.Fprintf(b, "len=%d;", t.Len())
	}

	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array:
		describeType(b, t.Elem(), seen)

	case reflect.Map:
		describeType(b, t.Key(), seen)
		describeType(b, t.Elem(), seen)

	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)

			if !f.IsExported() {
				continue
			}

			fmt.Fprintf(b, "%s:%s;", f.Name, f.Tag.Get("json"))
			describeType(b, f.Type, seen)
		}
	}
}

func schemaName(t reflect.Type) string {
	if t.Name() != "" {
		return t.PkgPath() + "." + t.Name()
	}

	switch t.Kind() {
	case reflect.Slice:
		return "[]" + schemaName(t.Elem())
	case reflect.Pointer:
		return "*" + schemaName(t.Elem())
	default:
		return t.String()
	}
}

func Op[I, O any](service, name, version string, options ...OperationOption) Operation[I, O] {
	s := OperationSpec{
		Service:    service,
		Name:       name,
		Version:    version,
		InputType:  typeName[I](),
		OutputType: typeName[O](),
	}

	for _, option := range options {
		option(&s)
	}

	return Operation[I, O]{s}
}

type OperationOption func(*OperationSpec)

func Reversible() OperationOption { return func(s *OperationSpec) { s.Reversible = true } }
func ReadOnly() OperationOption   { return func(s *OperationSpec) { s.ReadOnly = true } }
func Atomic() OperationOption     { return func(s *OperationSpec) { s.Atomic = true } }

type Compensation[I, O any] struct {
	Input        I      `json:"input"`
	Output       O      `json:"output"`
	OriginalStep string `json:"original_step"`
	Reason       string `json:"reason"`
}

type Binding struct {
	invalid string
	spec    OperationSpec

	execute func(Call, json.RawMessage) (json.RawMessage, error)
	atomic  func(Transaction, json.RawMessage) (json.RawMessage, error)
	undo    func(Call, json.RawMessage) (json.RawMessage, error)
}

type Validator interface{ Validate() error }

func validateValue[T any](v T) error {
	if x, ok := any(v).(Validator); ok {
		return x.Validate()
	}

	if x, ok := any(&v).(Validator); ok {
		return x.Validate()
	}

	return nil
}

func decode[T any](raw json.RawMessage) (T, error) {
	var v T

	if err := json.Unmarshal(raw, &v); err != nil {
		return v, fmt.Errorf("decode %s: %w", typeName[T](), err)
	}

	return v, validateValue(v)
}

func encode[T any](v T) (json.RawMessage, error) {
	if err := validateValue(v); err != nil {
		return nil, err
	}

	return json.Marshal(v)
}

// Bind creates a managed handler. All side effects inside fn must go through
// Effect or Local; direct side effects cannot be made safe by this signature.
func Bind[I, O any](op Operation[I, O], fn func(Call, I) (O, error)) Binding {
	if fn == nil {
		return Binding{invalid: "nil handler"}
	}

	return Binding{spec: op.spec, execute: func(call Call, raw json.RawMessage) (json.RawMessage, error) {
		in, err := decode[I](raw)
		if err != nil {
			return nil, Reject("invalid_input")
		}

		out, err := fn(call, in)
		if err != nil {
			return nil, err
		}

		b, err := encode(out)
		if err != nil {
			return nil, Attention("invalid_output")
		}

		return b, nil
	}}
}

func WithCompensation[I, O any](b Binding, fn func(Call, Compensation[I, O]) (Unit, error)) Binding {
	if fn == nil || b.spec.InputType != typeName[I]() || b.spec.OutputType != typeName[O]() {
		b.invalid = "invalid compensation handler or types"

		return b
	}

	b.undo = func(c Call, raw json.RawMessage) (json.RawMessage, error) {
		in, err := decode[Compensation[I, O]](raw)
		if err != nil {
			return nil, Attention("invalid_compensation")
		}

		out, err := fn(c, in)
		if err != nil {
			return nil, err
		}

		return encode(out)
	}

	return b
}

func BindAtomic[I, O any](op Operation[I, O], fn func(Transaction, I) (O, error)) Binding {
	if fn == nil {
		return Binding{invalid: "nil atomic handler"}
	}

	return Binding{spec: op.spec, atomic: func(tx Transaction, raw json.RawMessage) (json.RawMessage, error) {
		in, err := decode[I](raw)
		if err != nil {
			return nil, Reject("invalid_input")
		}

		out, err := fn(tx, in)
		if err != nil {
			return nil, err
		}

		b, err := encode(out)
		if err != nil {
			return nil, Attention("invalid_output")
		}

		return b, nil
	}}
}

type Service struct {
	Name     string
	Bindings []Binding
	invalid  string
}

func Provide(name string, bindings ...Binding) Service {
	return Service{Name: name, Bindings: bindings}
}

// BindService is used by generated bindings to validate an implementation
// before taking method values (which panics on a nil interface).
func BindService(name string, server any, build func() []Binding) Service {
	if nilLike(server) || build == nil {
		return Service{Name: name, invalid: "nil service implementation"}
	}

	return Provide(name, build()...)
}

func nilLike(v any) bool {
	if v == nil {
		return true
	}

	r := reflect.ValueOf(v)

	switch r.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return r.IsNil()
	default:
		return false
	}
}
