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
	// Operation describes a typed step. A shared contract has no local service.
	// Workflow and node builders capture the settings when Build is called.
	Operation[I, O any] struct {
		spec         *OperationSpec
		service      *Service
		bound        *Binding
		fromContract bool
	}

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

// NewOperation declares a v1 operation. Pass a *Service for local registration,
// or its name for a shared contract. Use [Operation.On] to bind a shared
// contract to a worker. Supplying a handler is shorthand for [Operation.Bind].
func NewOperation[I, O any, S string | *Service](
	service S,
	name string,
	handler ...func(Call, I) (O, error),
) Operation[I, O] {
	spec := &OperationSpec{
		Name:       name,
		Version:    defaultContractVersion,
		InputType:  typeName[I](),
		OutputType: typeName[O](),
	}
	op := Operation[I, O]{spec: spec}

	switch s := any(service).(type) {
	case string:
		spec.Service = s

	case *Service:
		if s == nil {
			return Operation[I, O]{}
		}

		spec.Service = s.Name
		op.service = s
	}

	switch len(handler) {
	case 0:
		return op
	case 1:
		return op.Bind(handler[0])
	default:
		return op.invalid("multiple handlers")
	}
}

// On returns a private copy for a worker with the same service name.
// It copies the contract without copying any handlers.
func (op Operation[I, O]) On(service *Service) Operation[I, O] {
	if service == nil {
		return Operation[I, O]{}
	}

	spec := op.definition()

	if spec.Service != service.Name {
		service.invalid = "binding service mismatch"

		return Operation[I, O]{}
	}

	return Operation[I, O]{spec: &spec, service: service, fromContract: true}
}

func (op Operation[I, O]) invalid(reason string) Operation[I, O] {
	if op.service != nil {
		op.service.invalid = reason + " for operation " + op.spec.Name
	}

	return Operation[I, O]{}
}

// Func adapts a plain function for [Operation.Bind] or [NewOperation].
func Func[I, O any](fn func(I) O) func(Call, I) (O, error) {
	if fn == nil {
		return nil
	}

	return func(_ Call, input I) (O, error) { return fn(input), nil }
}

func (op Operation[I, O]) definition() OperationSpec {
	if op.spec == nil {
		return OperationSpec{}
	}

	return *op.spec
}

func (op Operation[I, O]) configure(set func(*OperationSpec)) Operation[I, O] {
	if op.spec == nil {
		return op
	}

	if op.service == nil {
		// Shared declarations can be reused by concurrent workers.
		spec := *op.spec
		op.spec = &spec
	}

	set(op.spec)

	return op
}

// Version sets the operation version independently of the workflow version.
func (op Operation[I, O]) Version(version string) Operation[I, O] {
	return op.configure(func(s *OperationSpec) { s.Version = version })
}

// ReadOnly declares that the operation has no mutable business effects.
// Relay can batch read-only collection items and omit them from recovery.
func (op Operation[I, O]) ReadOnly() Operation[I, O] {
	return op.configure(func(s *OperationSpec) { s.ReadOnly = true })
}

// WithAttemptTimeout sets a handler deadline. Zero uses Config.AttemptTimeout.
func (op Operation[I, O]) WithAttemptTimeout(timeout time.Duration) Operation[I, O] {
	return op.configure(func(s *OperationSpec) { s.AttemptTimeout = timeout })
}

// Reversible declares that a shared contract requires a compensation handler.
func (op Operation[I, O]) Reversible() Operation[I, O] {
	return op.configure(func(s *OperationSpec) { s.Reversible = true })
}

// Atomic declares a shared SQL contract. For local handlers, [Operation.BindAtomic] sets this automatically.
func (op Operation[I, O]) Atomic() Operation[I, O] {
	return op.configure(func(s *OperationSpec) { s.Atomic = true })
}

// Compensation carries the original input and confirmed output to an undo handler.
type Compensation[I, O any] struct {
	Input        I      `json:"input"`
	Output       O      `json:"output"`
	OriginalStep string `json:"original_step"`
	Reason       string `json:"reason"`
}

// Binding connects a declared operation to its local implementation.
type Binding struct {
	spec *OperationSpec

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

// BindFunc registers a plain Go function. Use [Operation.ReadOnly] when
// the function has no business side effects.
func (op Operation[I, O]) BindFunc(fn func(I) O) Operation[I, O] {
	return op.Bind(Func(fn))
}

// Bind registers a managed handler on the local service and returns the operation.
// Use [Effect] or [Local] for side effects. Direct I/O can repeat on every attempt.
func (op Operation[I, O]) Bind(fn func(Call, I) (O, error)) Operation[I, O] {
	if fn == nil {
		return op.invalid("nil handler")
	}

	return op.register(&Binding{execute: bindHandler(fn)})
}

// BindAtomic registers a SQL handler and marks a local operation atomic.
// Shared contracts must declare [Operation.Atomic] before [Operation.On].
// Use only the supplied transaction. Returning an error rolls back business
// changes and the successful result together.
func (op Operation[I, O]) BindAtomic(fn func(Transaction, I) (O, error)) Operation[I, O] {
	if fn == nil {
		return op.invalid("nil atomic handler")
	}

	return op.register(&Binding{atomic: bindHandler(fn)})
}

func (op Operation[I, O]) register(b *Binding) Operation[I, O] {
	if op.service == nil {
		return Operation[I, O]{}
	}

	if b.atomic != nil && !op.fromContract {
		op.spec.Atomic = true
	}

	b.spec = op.spec
	op.service.Bindings = append(op.service.Bindings, b)
	op.bound = b

	return op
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

// WithCompensation registers an undo handler after [Operation.Bind].
func (op Operation[I, O]) WithCompensation(fn func(Call, Compensation[I, O]) (Unit, error)) Operation[I, O] {
	if fn == nil || op.bound == nil || op.bound.execute == nil || op.bound.undo != nil {
		return op.invalid("invalid compensation handler")
	}

	if !op.fromContract {
		op.spec.Reversible = true
	}

	op.bound.undo = func(c Call, raw json.RawMessage) (json.RawMessage, error) {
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

	return op
}

// Service groups the local bindings for one service identity.
type Service struct {
	Name     string
	Bindings []*Binding
	invalid  string
}

// NewService creates a service for registering handlers before [NodeBuilder.Build].
func NewService(name string) *Service {
	return &Service{Name: name}
}

// BindService validates generated service implementations before taking
// method values, which would panic on a nil interface.
func BindService(name string, server any, register func(*Service)) *Service {
	service := NewService(name)

	if nilLike(server) || register == nil {
		service.invalid = "nil service implementation"

		return service
	}

	register(service)

	return service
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
