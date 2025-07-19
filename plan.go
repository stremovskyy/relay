package relay

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"sort"
	"strings"
)

var (
	digestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
	identifier    = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_.-]{0,63}$`)
)

type Expr struct {
	Node     string          `json:"node,omitempty"`
	Path     []string        `json:"path,omitempty"`
	Fields   map[string]Expr `json:"fields,omitempty"`
	Constant json.RawMessage `json:"constant,omitempty"`
}

type (
	Value[T any] interface{ RelayRef() Ref[T] }
	Action       interface {
		relayAction() (*Builder, Expr)
		relayType() reflect.Type
	}
)

type Ref[T any] struct {
	builder *Builder
	expr    Expr
}

func (r Ref[T]) relayType() reflect.Type       { return reflect.TypeFor[T]() }
func (r Ref[T]) RelayRef() Ref[T]              { return r }
func (r Ref[T]) relayAction() (*Builder, Expr) { return r.builder, r.expr }

type Builder struct {
	nodes  []NodeSpec
	counts map[string]int
	errors []error
	sealed bool
}

func (b *Builder) bad(format string, a ...any) { b.errors = append(b.errors, fmt.Errorf(format, a...)) }

func (b *Builder) check(ref Action) Expr {
	if nilLike(ref) {
		b.bad("nil reference")

		return Expr{}
	}

	other, expr := ref.relayAction()

	if other != b {
		b.bad("reference belongs to another plan")
	}

	return expr
}

// Field projects a JSON object field without executing a function or I/O.
// Generated typed result wrappers use this function for field accessors.
func Field[I, O any](from Value[I], path ...string) Ref[O] {
	if nilLike(from) {
		return Ref[O]{}
	}

	r := from.RelayRef()

	if r.builder == nil {
		return Ref[O]{}
	}

	t := reflect.TypeFor[I]()

	for _, p := range path {
		for t.Kind() == reflect.Pointer {
			t = t.Elem()
		}

		if t.Kind() != reflect.Struct {
			r.builder.bad("field %q is not on a struct", p)
			break
		}

		found := false

		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			tag := strings.Split(f.Tag.Get("json"), ",")[0]

			if tag == "" {
				tag = f.Name
			}

			if f.IsExported() && tag == p {
				t = f.Type
				found = true
				break
			}
		}

		if !found {
			r.builder.bad("unknown JSON field %q", p)
			break
		}
	}

	if t != reflect.TypeFor[O]() {
		r.builder.bad("field projection type mismatch: %s != %s", t, reflect.TypeFor[O]())
	}

	e := r.expr
	e.Path = append(append([]string(nil), e.Path...), path...)

	return Ref[O]{r.builder, e}
}

func Const[T any](b *Builder, v T) Ref[T] {
	if b == nil {
		return Ref[T]{}
	}

	if b.sealed {
		b.bad("plan already sealed")
	}

	raw, err := encode(v)
	if err != nil {
		b.bad("constant: %v", err)
	}

	return Ref[T]{b, Expr{Constant: raw}}
}

// Object is primarily for generated multi-argument plan methods. The field
// names are encoded JSON field names of T and are validated on construction.
func Object[T any](b *Builder, fields map[string]Action) Ref[T] {
	if b == nil {
		return Ref[T]{}
	}

	if b.sealed {
		b.bad("plan already sealed")
	}

	expected := make(map[string]reflect.Type)
	e := Expr{Fields: make(map[string]Expr, len(fields))}

	for k, v := range fields {
		e.Fields[k] = b.check(v)
	}

	t := reflect.TypeFor[T]()
	if t.Kind() != reflect.Struct {
		b.bad("Object target must be a struct")
	} else {
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)

			if !f.IsExported() {
				continue
			}

			tag := strings.Split(f.Tag.Get("json"), ",")[0]

			if tag == "-" {
				continue
			}

			if tag == "" {
				tag = f.Name
			}

			expected[tag] = f.Type
			value, ok := fields[tag]
			if !ok {
				b.bad("missing input field %s", tag)
			} else if !nilLike(value) && !value.relayType().AssignableTo(f.Type) {
				b.bad("input field %s: %s is not assignable to %s", tag, value.relayType(), f.Type)
			}
		}
	}

	for name := range fields {
		if _, ok := expected[name]; !ok {
			b.bad("unknown input field %s", name)
		}
	}

	if len(fields) == 0 {
		// An empty Fields map is omitted when a manifest is serialized.
		e = Expr{Constant: json.RawMessage("{}")}
	}

	return Ref[T]{b, e}
}

type NodeSpec struct {
	ID           string        `json:"id"`
	Operation    OperationSpec `json:"operation"`
	Input        Expr          `json:"input"`
	Dependencies []string      `json:"dependencies"`
	After        bool          `json:"after,omitempty"`
	Each         bool          `json:"each,omitempty"`
}

func CallTask[I, O any](b *Builder, op Operation[I, O], in Value[I]) Ref[O] {
	if b == nil {
		return Ref[O]{}
	}

	if b.sealed {
		b.bad("plan already sealed")
	}

	if b.counts == nil {
		b.counts = make(map[string]int)
	}

	key := op.spec.Key()
	b.counts[key]++
	var e Expr
	if nilLike(in) {
		b.bad("nil task input")
	} else {
		e = b.check(in.RelayRef())
	}
	id := fmt.Sprintf("%s#%d", key, b.counts[key])
	b.nodes = append(b.nodes, NodeSpec{ID: id, Operation: op.spec, Input: e, Dependencies: dependencies(e)})

	return Ref[O]{b, Expr{Node: id}}
}

// Each seals the input collection before any child executes. Child IDs use the
// persisted array index. The group owner is the operation's service.
func Each[I, O any](b *Builder, op Operation[I, O], in Value[[]I]) Ref[[]O] {
	if b == nil {
		return Ref[[]O]{}
	}

	if b.sealed {
		b.bad("plan already sealed")
	}

	if nilLike(in) {
		b.bad("nil Each input")

		return Ref[[]O]{}
	}

	e := b.check(in.RelayRef())

	if b.counts == nil {
		b.counts = make(map[string]int)
	}

	key := op.spec.Key()
	b.counts[key]++
	id := fmt.Sprintf("%s#%d", key, b.counts[key])
	b.nodes = append(b.nodes, NodeSpec{ID: id, Operation: op.spec, Input: e, Dependencies: dependencies(e), Each: true})

	return Ref[[]O]{b, Expr{Node: id}}
}

type Recovery string

const (
	Manual     Recovery = "manual"
	Compensate Recovery = "compensate"
)

type Plan[O any] struct {
	Result       Value[O]
	AfterSuccess []Action
	OnFailure    Recovery
}
type Manifest struct {
	Protocol   int        `json:"protocol"`
	Name       string     `json:"name"`
	Version    string     `json:"version"`
	InputType  string     `json:"input_type"`
	OutputType string     `json:"output_type"`
	Nodes      []NodeSpec `json:"nodes"`
	Result     string     `json:"result"`
	Recovery   Recovery   `json:"recovery"`
	Hash       string     `json:"hash"`
}
type (
	Workflow[I, O any] struct{ manifest Manifest }
	Definition         interface{ Definition() Manifest }
)

func (w Workflow[I, O]) Definition() Manifest { return cloneManifest(w.manifest) }
func cloneManifest(m Manifest) Manifest {
	b, _ := json.Marshal(m)
	var out Manifest
	_ = json.Unmarshal(b, &out)

	return out
}

func Define[I, O any](name, version string, build func(*Builder, Ref[I]) Plan[O]) (Workflow[I, O], error) {
	var w Workflow[I, O]

	if build == nil {
		return w, fmt.Errorf("%w: nil builder", ErrInvalidPlan)
	}

	b := &Builder{counts: make(map[string]int)}
	p := build(b, Ref[I]{b, Expr{Node: "$input"}})
	b.sealed = true

	if nilLike(p.Result) {
		b.bad("missing Result")
	}

	var result Expr

	if !nilLike(p.Result) {
		result = b.check(p.Result.RelayRef())
	}

	if result.Node == "" || result.Node == "$input" || len(result.Path) != 0 {
		b.bad("Result must be a complete operation output")
	}

	nodes := make(map[string]*NodeSpec, len(b.nodes))

	for i := range b.nodes {
		nodes[b.nodes[i].ID] = &b.nodes[i]
	}

	main := make(map[string]bool)
	var mark func(string, map[string]bool)
	mark = func(id string, set map[string]bool) {
		if id == "$input" || set[id] {
			return
		}

		n, ok := nodes[id]

		if !ok {
			b.bad("missing dependency %q", id)

			return
		}

		set[id] = true

		for _, d := range n.Dependencies {
			mark(d, set)
		}
	}
	mark(result.Node, main)
	after := make(map[string]bool)

	for _, a := range p.AfterSuccess {
		e := b.check(a)

		if e.Node == "" || e.Node == "$input" || len(e.Path) > 0 {
			b.bad("AfterSuccess requires a complete action")
		}

		if main[e.Node] {
			b.bad("main operation also declared AfterSuccess")
		}

		mark(e.Node, after)
	}

	for i := range b.nodes {
		n := &b.nodes[i]

		if !main[n.ID] && !after[n.ID] {
			b.bad("unused operation %s", n.ID)
		}

		n.After = !main[n.ID]

		if n.After && !contains(n.Dependencies, result.Node) {
			n.Dependencies = append(n.Dependencies, result.Node)
			sort.Strings(n.Dependencies)
		}
	}

	if len(b.errors) > 0 {
		return w, fmt.Errorf("%w: %v", ErrInvalidPlan, errors.Join(b.errors...))
	}

	recovery := p.OnFailure

	if recovery == "" {
		recovery = Manual
	}

	m := Manifest{
		Protocol:   1,
		Name:       name,
		Version:    version,
		InputType:  typeName[I](),
		OutputType: typeName[O](),
		Nodes:      b.nodes,
		Result:     result.Node,
		Recovery:   recovery,
	}

	if err := validateManifest(m); err != nil {
		return w, err
	}

	raw, _ := json.Marshal(m)
	sum := sha256.Sum256(raw)
	m.Hash = hex.EncodeToString(sum[:])
	w.manifest = m

	return w, nil
}

func MustDefine[I, O any](name, version string, build func(*Builder, Ref[I]) Plan[O]) Workflow[I, O] {
	w, err := Define(name, version, build)
	if err != nil {
		panic(err)
	}

	return w
}

func dependencies(e Expr) []string {
	set := map[string]bool{}
	var visit func(Expr)
	visit = func(x Expr) {
		if x.Node != "" && x.Node != "$input" {
			set[x.Node] = true
		}

		for _, v := range x.Fields {
			visit(v)
		}
	}
	visit(e)
	out := make([]string, 0, len(set))

	for k := range set {
		out = append(out, k)
	}

	sort.Strings(out)

	return out
}

func usesInput(e Expr) bool {
	if e.Node == "$input" {
		return true
	}

	for _, v := range e.Fields {
		if usesInput(v) {
			return true
		}
	}

	return false
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}

	return false
}

func (m Manifest) node(id string) (NodeSpec, bool) {
	for _, n := range m.Nodes {
		if n.ID == id {
			return n, true
		}
	}

	return NodeSpec{}, false
}

func (m Manifest) authority() string { n, _ := m.node(m.Result); return n.Operation.Service }
func (m Manifest) services(mainOnly bool) []string {
	set := map[string]bool{}

	for _, n := range m.Nodes {
		if !mainOnly || !n.After {
			set[n.Operation.Service] = true
		}
	}

	out := make([]string, 0, len(set))

	for s := range set {
		out = append(out, s)
	}

	sort.Strings(out)

	return out
}

func validateManifest(m Manifest) error {
	bad := func(f string, a ...any) error { return fmt.Errorf("%w: %s", ErrInvalidPlan, fmt.Sprintf(f, a...)) }

	if m.Protocol != 1 || !identifier.MatchString(m.Name) || !identifier.MatchString(m.Version) {
		return bad("invalid workflow identity")
	}

	if len(m.Nodes) == 0 || len(m.Nodes) > 128 {
		return bad("plan must have 1..128 operations")
	}

	seen := map[string]NodeSpec{}

	for _, n := range m.Nodes {
		if _, ok := seen[n.ID]; ok {
			return bad("duplicate node %s", n.ID)
		}

		o := n.Operation

		if !identifier.MatchString(o.Service) || !identifier.MatchString(o.Name) || !identifier.MatchString(o.Version) {
			return bad("invalid operation identity")
		}

		if o.Reversible && o.ReadOnly {
			return bad("read-only operation cannot declare compensation")
		}

		if o.Atomic && o.Reversible {
			return bad("atomic reversible handlers are not supported; use Local in a managed handler")
		}

		seen[n.ID] = n
	}

	if n, ok := seen[m.Result]; !ok || n.After {
		return bad("missing main Result")
	}

	colors := map[string]int{}
	var visit func(string) error
	visit = func(id string) error {
		if colors[id] == 1 {
			return bad("dependency cycle")
		}

		if colors[id] == 2 {
			return nil
		}

		n, ok := seen[id]

		if !ok {
			return bad("unknown dependency %s", id)
		}

		colors[id] = 1

		for _, d := range n.Dependencies {
			dn, ok := seen[d]

			if !ok {
				return bad("unknown dependency %s", d)
			}

			if !n.After && dn.After {
				return bad("main operation depends on AfterSuccess")
			}

			if err := visit(d); err != nil {
				return err
			}
		}

		colors[id] = 2

		return nil
	}

	for id := range seen {
		if err := visit(id); err != nil {
			return err
		}
	}

	if m.Recovery != Manual && m.Recovery != Compensate {
		return bad("unknown recovery policy")
	}

	return nil
}

// DOT returns a reviewable dependency graph; it performs no I/O or execution.
func (m Manifest) DOT() string {
	var b strings.Builder
	b.WriteString("digraph relay {\n  rankdir=LR;\n")

	for _, n := range m.Nodes {
		style := "solid"

		if n.After {
			style = "dashed"
		}

		fmt.Fprintf(&b, "  %q [label=%q, style=%q];\n", n.ID, n.Operation.Key(), style)

		for _, d := range n.Dependencies {
			fmt.Fprintf(&b, "  %q -> %q;\n", d, n.ID)
		}
	}

	b.WriteString("}\n")

	return b.String()
}

func digest(b []byte) string { x := sha256.Sum256(b); return hex.EncodeToString(x[:]) }
