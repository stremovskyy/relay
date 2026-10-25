package relay

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"
)

const defaultContractVersion = "v1"

// Unit represents a successful operation with no result fields.
type Unit struct{}

type (
	// Operation is a typed declaration shared with its handler during setup.
	// Build and NewNode each capture the settings at the time of the call.
	Operation[I, O any] struct{ spec *OperationSpec }

	// OperationSpec records the identity, schemas and execution mode of an operation.
	OperationSpec struct {
		Service        string        `json:"service"`
		Name           string        `json:"name"`
		Version        string        `json:"version"`
		InputType      string        `json:"input_type"`
		OutputType     string        `json:"output_type"`
		Reversible     bool          `json:"reversible,omitempty"`
		ReadOnly       bool          `json:"read_only,omitempty"`
		Atomic         bool          `json:"atomic,omitempty"`
		AttemptTimeout time.Duration `json:"attempt_timeout,omitempty"`
		Retry          *RetryPolicy  `json:"retry,omitempty"`
	}
)

// Key returns the versioned service/name@version identity.
func (s OperationSpec) Key() string { return s.Service + "/" + s.Name + "@" + s.Version }

// The plan owns scheduling. One binding can serve workflows with different retry policies.
func (s OperationSpec) matches(other OperationSpec) bool {
	s.Retry, other.Retry = nil, nil
	s.AttemptTimeout, other.AttemptTimeout = 0, 0

	return s == other
}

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

// Op declares an operation. Define checks the identity when building the plan.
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

	return Operation[I, O]{spec: &s}
}

func (op Operation[I, O]) definition() OperationSpec {
	if op.spec == nil {
		return OperationSpec{}
	}

	return *op.spec
}

// ReadOnly declares that the operation has no mutable business effects.
// Relay can batch read-only collection items and omit them from recovery.
// Call it during setup, before building workflows or creating nodes.
func (op Operation[I, O]) ReadOnly() Operation[I, O] {
	if op.spec != nil {
		op.spec.ReadOnly = true
	}

	return op
}

// OperationOption configures an operation at declaration time.
type OperationOption func(*OperationSpec)

// WithVersion overrides the operation version for [NewOperation] or [Handle].
func WithVersion(version string) OperationOption {
	return func(s *OperationSpec) { s.Version = version }
}

// WithAttemptTimeout sets a plan-specific handler deadline. Zero uses Config.AttemptTimeout.
func WithAttemptTimeout(timeout time.Duration) OperationOption {
	return func(s *OperationSpec) { s.AttemptTimeout = timeout }
}

// Reversible requires a matching compensation handler.
func Reversible() OperationOption { return func(s *OperationSpec) { s.Reversible = true } }

// Atomic requires a handler bound with BindAtomic.
func Atomic() OperationOption { return func(s *OperationSpec) { s.Atomic = true } }

// Compensation carries the original input and confirmed output to an undo handler.
type Compensation[I, O any] struct {
	Input        I      `json:"input"`
	Output       O      `json:"output"`
	OriginalStep string `json:"original_step"`
	Reason       string `json:"reason"`
}

// Binding connects a declared operation to its local implementation.
type Binding struct {
	invalid string
	spec    *OperationSpec

	execute func(Call, json.RawMessage) (json.RawMessage, error)
	atomic  func(Transaction, json.RawMessage) (json.RawMessage, error)
	undo    func(Call, json.RawMessage) (json.RawMessage, error)
}

// Validator checks values before encoding and after decoding.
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

	return Binding{spec: op.spec, execute: bindHandler(fn)}
}

// BindAtomic binds a local SQL handler. Use only the supplied transaction.
// Returning an error rolls back business changes and the successful result together.
func BindAtomic[I, O any](op Operation[I, O], fn func(Transaction, I) (O, error)) Binding {
	if fn == nil {
		return Binding{invalid: "nil atomic handler"}
	}

	return Binding{spec: op.spec, atomic: bindHandler(fn)}
}

func bindHandler[C, I, O any](fn func(C, I) (O, error)) func(C, json.RawMessage) (json.RawMessage, error) {
	return func(call C, raw json.RawMessage) (json.RawMessage, error) {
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
	}
}

// WithCompensation attaches a managed undo handler to a reversible binding.
func WithCompensation[I, O any](b Binding, fn func(Call, Compensation[I, O]) (Unit, error)) Binding {
	if fn == nil || b.spec == nil || b.spec.InputType != typeName[I]() || b.spec.OutputType != typeName[O]() {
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

// Service groups the local bindings for one service identity.
type Service struct {
	Name     string
	Bindings []Binding
	invalid  string
}

// NewService creates a service for registering handlers before [NewNode].
func NewService(name string, bindings ...Binding) *Service {
	return &Service{Name: name, Bindings: bindings}
}

// Handle registers a handler on service during setup. It defaults to v1.
// Use Op and Bind separately when the contract is shared with another service.
func Handle[I, O any](
	service *Service,
	name string,
	fn func(Call, I) (O, error),
	options ...OperationOption,
) Operation[I, O] {
	if service == nil {
		return Operation[I, O]{}
	}

	op := Op[I, O](service.Name, name, defaultContractVersion, options...)
	service.Bindings = append(service.Bindings, Bind(op, fn))

	return op
}

// NewOperation registers a plain Go function on service. It defaults to v1.
// Use [Operation.ReadOnly] for computations without side effects.
// Use [Handle] for managed effects, errors or retries.
func NewOperation[I, O any](service *Service, name string, fn func(I) O, options ...OperationOption) Operation[I, O] {
	var handler func(Call, I) (O, error)

	if fn != nil {
		handler = func(_ Call, input I) (O, error) { return fn(input), nil }
	}

	return Handle(service, name, handler, options...)
}

// BindService is used by generated bindings to validate an implementation
// before taking method values (which panics on a nil interface).
func BindService(name string, server any, build func() []Binding) *Service {
	if nilLike(server) || build == nil {
		return &Service{Name: name, invalid: "nil service implementation"}
	}

	return NewService(name, build()...)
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
