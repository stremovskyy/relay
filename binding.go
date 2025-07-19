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
