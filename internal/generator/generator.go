// Package generator compiles annotated Go interfaces into typed Relay bindings.
// It does not execute user code or perform service discovery.
package generator

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

type (
	argument struct{ Name, Type string }
	method   struct {
		Name, Input, Output, Operation, Version, Undo string
		Args                                          []argument
		Atomic, ReadOnly                              bool
	}
)

type service struct {
	Name, ID string
	Methods  []method
}
type (
	plan  struct{ Name, Input, Output string }
	field struct{ Name, JSON, Type string }
)

func annotation(group *ast.CommentGroup, key string) []string {
	if group == nil {
		return nil
	}

	for _, c := range group.List {
		line := strings.TrimSpace(strings.TrimPrefix(c.Text, "//"))

		if strings.HasPrefix(line, "relay:"+key) {
			words := strings.Fields(line)

			if len(words) > 0 && words[0] == "relay:"+key {
				return words[1:]
			}
		}
	}

	return nil
}

func has(group *ast.CommentGroup, key string) bool {
	if group == nil {
		return false
	}

	for _, c := range group.List {
		if strings.TrimSpace(strings.TrimPrefix(c.Text, "//")) == "relay:"+key {
			return true
		}
	}

	return false
}

func text(fset *token.FileSet, node ast.Node) string {
	var b bytes.Buffer
	_ = format.Node(&b, fset, node)

	return b.String()
}

func upper(s string) string {
	r := []rune(s)

	if len(r) > 0 {
		r[0] = unicode.ToUpper(r[0])
	}

	return string(r)
}

func lower(s string) string {
	r := []rune(s)

	if len(r) > 0 {
		r[0] = unicode.ToLower(r[0])
	}

	return string(r)
}

func flatFields(fset *token.FileSet, fields *ast.FieldList) []argument {
	var out []argument

	if fields == nil {
		return out
	}

	for _, f := range fields.List {
		typ := text(fset, f.Type)
		if len(f.Names) == 0 {
			out = append(out, argument{Type: typ})
		} else {
			for _, name := range f.Names {
				out = append(out, argument{Name: name.Name, Type: typ})
			}
		}
	}

	return out
}

// Generate accepts a self-contained contract file. Every annotated service
// method is one unit of work. Multi-argument methods get a generated input DTO.
func Generate(filename string, source []byte) ([]byte, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filename, source, parser.ParseComments)
	if err != nil {
		return nil, err
	}

	var plans []plan

	for _, group := range file.Comments {
		for _, c := range group.List {
			words := strings.Fields(strings.TrimSpace(strings.TrimPrefix(c.Text, "//")))

			if len(words) > 0 && words[0] == "relay:plan" {
				if len(words) != 4 {
					return nil, fmt.Errorf("relaygen: expected //relay:plan Name Input Output")
				}

				plans = append(plans, plan{words[1], words[2], words[3]})
			}
		}
	}

	imports := map[string]string{}

	for _, im := range file.Imports {
		path, _ := strconv.Unquote(im.Path.Value)
		alias := path[strings.LastIndex(path, "/")+1:]

		if im.Name != nil {
			alias = im.Name.Name
		}

		if alias == "_" || alias == "." {
			continue
		}

		imports[alias] = path
	}

	if imports["relay"] != "github.com/stremovskyy/relay" {
		return nil, fmt.Errorf("relaygen: import github.com/stremovskyy/relay as relay")
	}

	structs := map[string][]field{}
	services := []service{}

	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)

		if !ok || gen.Tok != token.TYPE {
			continue
		}

		for _, spec := range gen.Specs {
			ts, ok := spec.(*ast.TypeSpec)

			if !ok {
				continue
			}

			if st, ok := ts.Type.(*ast.StructType); ok {
				for _, f := range st.Fields.List {
					if len(f.Names) != 1 || !f.Names[0].IsExported() {
						continue
					}

					tag := ""

					if f.Tag != nil {
						tag, _ = strconv.Unquote(f.Tag.Value)
					}

					jsonName := jsonTag(tag)

					if jsonName == "-" {
						continue
					}

					if jsonName == "" {
						jsonName = f.Names[0].Name
					}

					structs[ts.Name.Name] = append(
						structs[ts.Name.Name],
						field{f.Names[0].Name, jsonName, text(fset, f.Type)},
					)
				}
			}

			ann := annotation(ts.Doc, "service")
			if ann == nil {
				ann = annotation(gen.Doc, "service")
			}

			if ann == nil {
				continue
			}

			if len(ann) != 1 {
				return nil, fmt.Errorf("relaygen: service %s needs one service ID", ts.Name.Name)
			}

			iface, ok := ts.Type.(*ast.InterfaceType)

			if !ok {
				return nil, fmt.Errorf("relaygen: %s must be an interface", ts.Name.Name)
			}

			if ts.TypeParams != nil {
				return nil, fmt.Errorf("relaygen: generic service interfaces are unsupported")
			}

			svc := service{Name: ts.Name.Name, ID: ann[0]}
			undoMethods := map[string]bool{}

			for _, f := range iface.Methods.List {
				u := annotation(f.Doc, "undo")

				if len(u) > 0 {
					if len(u) != 1 {
						return nil, fmt.Errorf("relaygen: undo expects one method name")
					}

					undoMethods[u[0]] = true
				}
			}

			names := map[string]bool{}

			for _, f := range iface.Methods.List {
				if len(f.Names) != 1 {
					return nil, fmt.Errorf("relaygen: embedded interfaces are unsupported; make the contract explicit")
				}

				names[f.Names[0].Name] = true
			}

			for undo := range undoMethods {
				if !names[undo] {
					return nil, fmt.Errorf("relaygen: compensation method %s is missing", undo)
				}
			}

			for _, f := range iface.Methods.List {
				name := f.Names[0].Name

				if undoMethods[name] {
					continue
				}

				fn, ok := f.Type.(*ast.FuncType)

				if !ok {
					return nil, fmt.Errorf("relaygen: %s is not a method", name)
				}

				args := flatFields(fset, fn.Params)
				returns := flatFields(fset, fn.Results)

				if len(args) < 2 || len(returns) != 2 || returns[1].Type != "error" ||
					(args[0].Type != "relay.Call" && args[0].Type != "relay.Transaction") {
					return nil, fmt.Errorf(
						"relaygen: %s must be (relay.Call|relay.Transaction, input...) (output, error)",
						name,
					)
				}

				for _, a := range args {
					if strings.HasPrefix(a.Type, "...") {
						return nil, fmt.Errorf("relaygen: variadic operations are unsupported")
					}
				}

				m := method{
					Name:      name,
					Output:    returns[0].Type,
					Operation: lower(name),
					Version:   "v1",
					Atomic:    args[0].Type == "relay.Transaction",
					ReadOnly:  has(f.Doc, "readonly"),
				}
				op := annotation(f.Doc, "op")

				if len(op) > 0 {
					if len(op) != 2 {
						return nil, fmt.Errorf("relaygen: op requires name and version")
					}

					m.Operation, m.Version = op[0], op[1]
				}

				undo := annotation(f.Doc, "undo")

				if len(undo) > 0 {
					m.Undo = undo[0]
				}

				if m.Atomic && m.Undo != "" {
					return nil, fmt.Errorf("relaygen: use Local in a managed handler for a reversible operation")
				}

				for i, a := range args[1:] {
					if a.Name == "" {
						a.Name = fmt.Sprintf("arg%d", i)
					}

					m.Args = append(m.Args, a)
				}

				if len(m.Args) == 1 {
					m.Input = m.Args[0].Type
				} else {
					m.Input = svc.Name + name + "Input"
				}
				svc.Methods = append(svc.Methods, m)
			}

			if len(svc.Methods) == 0 {
				return nil, fmt.Errorf("relaygen: %s has no forward operations", svc.Name)
			}

			services = append(services, svc)
		}
	}

	if len(services) == 0 {
		return nil, fmt.Errorf("relaygen: no //relay:service interfaces")
	}

	var b bytes.Buffer
	sum := sha256.Sum256(source)
	fmt.Fprintf(
		&b,
		"// Code generated by relaygen; DO NOT EDIT.\n// Contract SHA256: %x\n\npackage %s\n\n",
		sum,
		file.Name.Name,
	)
	var body bytes.Buffer

	for _, svc := range services {
		fmt.Fprintf(&body, "type %sPlan struct { builder *relay.Builder }\n\n", svc.Name)

		for _, m := range svc.Methods {
			if len(m.Args) > 1 {
				fmt.Fprintf(&body, "type %s struct {\n", m.Input)

				for _, a := range m.Args {
					fmt.Fprintf(&body, "%s %s `json:%q`\n", upper(a.Name), a.Type, a.Name)
				}

				body.WriteString("}\n\n")
			}

			opvar := svc.Name + m.Name + "Operation"
			fmt.Fprintf(
				&body,
				"var %s = relay.Op[%s, %s](%q, %q, %q",
				opvar,
				m.Input,
				m.Output,
				svc.ID,
				m.Operation,
				m.Version,
			)

			if m.Atomic {
				body.WriteString(", relay.Atomic()")
			}

			if m.ReadOnly {
				body.WriteString(", relay.ReadOnly()")
			}

			if m.Undo != "" {
				body.WriteString(", relay.Reversible()")
			}

			body.WriteString(")\n\n")
			wrapper := svc.Name + m.Name + "Result"
			fmt.Fprintf(&body, "type %s struct { relay.Ref[%s] }\n", wrapper, m.Output)

			for _, f := range structs[strings.TrimPrefix(m.Output, "*")] {
				if f.Name == "Ref" || f.Name == "RelayRef" {
					continue
				}

				fmt.Fprintf(
					&body,
					"func (r %s) %s() relay.Ref[%s] { return relay.Field[%s, %s](r.Ref, %q) }\n",
					wrapper,
					f.Name,
					f.Type,
					m.Output,
					f.Type,
					f.JSON,
				)
			}

			fmt.Fprintf(&body, "func (p %sPlan) %s(", svc.Name, m.Name)

			for i, a := range m.Args {
				if i > 0 {
					body.WriteString(", ")
				}

				fmt.Fprintf(&body, "%s relay.Value[%s]", a.Name, a.Type)
			}

			fmt.Fprintf(&body, ") %s {\n", wrapper)
			if len(m.Args) > 1 {
				fmt.Fprintf(&body, "input := relay.Object[%s](p.builder, map[string]relay.Action{\n", m.Input)

				for _, a := range m.Args {
					fmt.Fprintf(&body, "%q: %s.RelayRef(),\n", a.Name, a.Name)
				}

				body.WriteString("})\n")
				fmt.Fprintf(&body, "return %s{relay.CallTask(p.builder, %s, input)}\n}\n", wrapper, opvar)
			} else {
				fmt.Fprintf(&body, "return %s{relay.CallTask(p.builder, %s, %s)}\n}\n", wrapper, opvar, m.Args[0].Name)
			}

			if len(m.Args) == 1 {
				fmt.Fprintf(
					&body,
					"func (p %sPlan) %sEach(in relay.Value[[]%s]) relay.Ref[[]%s] { return relay.Each(p.builder, %s, in) }\n\n",
					svc.Name,
					m.Name,
					m.Input,
					m.Output,
					opvar,
				)
			}
		}

		fmt.Fprintf(
			&body,
			"func Bind%s(server %s) relay.Service {\n return relay.BindService(%q, server, func() []relay.Binding { return []relay.Binding{\n",
			svc.Name,
			svc.Name,
			svc.ID,
		)

		for _, m := range svc.Methods {
			opvar := svc.Name + m.Name + "Operation"
			bind := "relay.Bind"
			scope := "relay.Call"

			if m.Atomic {
				bind = "relay.BindAtomic"
				scope = "relay.Transaction"
			}

			if m.Undo != "" {
				fmt.Fprintf(&body, "relay.WithCompensation[%s, %s](", m.Input, m.Output)
			}

			if len(m.Args) == 1 {
				fmt.Fprintf(&body, "%s(%s, server.%s)", bind, opvar, m.Name)
			} else {
				fmt.Fprintf(&body, "%s(%s, func(c %s, in %s) (%s, error) { return server.%s(c", bind, opvar, scope, m.Input, m.Output, m.Name)

				for _, a := range m.Args {
					fmt.Fprintf(&body, ", in.%s", upper(a.Name))
				}

				body.WriteString(") })")
			}

			if m.Undo != "" {
				fmt.Fprintf(&body, ", server.%s)", m.Undo)
			}

			body.WriteString(",\n")
		}

		body.WriteString("} })\n}\n\n")
	}

	for _, p := range plans {
		fmt.Fprintf(&body, "type %sPlan struct { Input relay.Ref[%s]\n", p.Name, p.Input)

		for _, svc := range services {
			fmt.Fprintf(&body, "%s %sPlan\n", svc.Name, svc.Name)
		}

		body.WriteString("}\n")
		fmt.Fprintf(
			&body,
			"func Define%s(name, version string, build func(*%sPlan) relay.Plan[%s]) (relay.Workflow[%s, %s], error) {\n",
			p.Name,
			p.Name,
			p.Output,
			p.Input,
			p.Output,
		)
		fmt.Fprintf(
			&body,
			"if build == nil { return relay.Workflow[%s, %s]{}, relay.ErrInvalidPlan }\n",
			p.Input,
			p.Output,
		)
		fmt.Fprintf(
			&body,
			"return relay.Define(name, version, func(b *relay.Builder, in relay.Ref[%s]) relay.Plan[%s] { return build(&%sPlan{Input: in,\n",
			p.Input,
			p.Output,
			p.Name,
		)

		for _, svc := range services {
			fmt.Fprintf(&body, "%s: %sPlan{builder:b},\n", svc.Name, svc.Name)
		}

		body.WriteString("}) })\n}\n")
		fmt.Fprintf(
			&body,
			"func Must%s(name, version string, build func(*%sPlan) relay.Plan[%s]) relay.Workflow[%s, %s] { w, err := Define%s(name, version, build); if err != nil { panic(err) }; return w }\n",
			p.Name,
			p.Name,
			p.Output,
			p.Input,
			p.Output,
			p.Name,
		)
		fmt.Fprintf(
			&body,
			"type %sClient struct { node *relay.Node; workflow relay.Workflow[%s, %s] }\n",
			p.Name,
			p.Input,
			p.Output,
		)
		fmt.Fprintf(
			&body,
			"func New%sClient(node *relay.Node, workflow relay.Workflow[%s, %s]) *%sClient { return &%sClient{node: node, workflow: workflow} }\n",
			p.Name,
			p.Input,
			p.Output,
			p.Name,
			p.Name,
		)
		fmt.Fprintf(
			&body,
			"func (c *%sClient) %s(ctx context.Context, key relay.Key, in %s) (relay.Run[%s], error) { return relay.Start(ctx, c.node, c.workflow, key, in) }\n",
			p.Name,
			p.Name,
			p.Input,
			p.Output,
		)
		fmt.Fprintf(
			&body,
			"func (c *%sClient) %sAtomic(ctx context.Context, key relay.Key, in %s, prepare func(relay.Transaction)error) (relay.Run[%s], error) { return relay.StartAtomic(ctx,c.node,c.workflow,key,in,prepare) }\n",
			p.Name,
			p.Name,
			p.Input,
			p.Output,
		)
	}

	// Only import packages actually referenced by generated type expressions.
	needed := map[string]string{"relay": "github.com/stremovskyy/relay"}

	if len(plans) > 0 {
		needed["context"] = "context"
	}

	for alias, path := range imports {
		if alias == "relay" {
			continue
		}

		if strings.Contains(body.String(), alias+".") {
			needed[alias] = path
		}
	}

	aliases := make([]string, 0, len(needed))

	for alias := range needed {
		aliases = append(aliases, alias)
	}

	sort.Strings(aliases)
	b.WriteString("import (\n")

	for _, alias := range aliases {
		fmt.Fprintf(&b, "%s %q\n", alias, needed[alias])
	}

	b.WriteString(")\n\n")
	b.Write(body.Bytes())
	formatted, err := format.Source(b.Bytes())
	if err != nil {
		return nil, fmt.Errorf("relaygen: generated code did not parse: %w\n%s", err, b.String())
	}

	return formatted, nil
}

func jsonTag(tag string) string {
	// reflect.StructTag is standard and handles escaped quoted tags correctly.
	return strings.Split(reflect.StructTag(tag).Get("json"), ",")[0]
}
