package generator

import (
	"bytes"
	"fmt"
	"unicode"
)

func writeService(b *bytes.Buffer, svc service, withPlan bool) {
	if withPlan {
		fmt.Fprintf(b, "type %sPlan struct { builder *relay.Builder }\n\n", svc.Name)
	}

	for _, m := range svc.Methods {
		if len(m.Args) > 1 {
			fmt.Fprintf(b, "type %s struct {\n", m.Input)

			for _, a := range m.Args {
				fmt.Fprintf(b, "%s %s `json:%q`\n", firstCase(a.Name, unicode.ToUpper), a.Type, a.Name)
			}

			b.WriteString("}\n\n")
		}

		fmt.Fprintf(b, "var %s%sOperation = relay.NewOperation[%s, %s](relay.NewService(%q), %q)",
			svc.Name, m.Name, m.Input, m.Output, svc.ID, m.Operation)

		if m.Version != "" {
			fmt.Fprintf(b, ".Version(%q)", m.Version)
		}

		if m.Atomic {
			b.WriteString(".Atomic()")
		}

		if m.Undo != "" {
			b.WriteString(".Reversible()")
		}

		if m.ReadOnly {
			b.WriteString(".ReadOnly()")
		}

		b.WriteString("\n\n")

		if withPlan {
			writeCall(b, svc.Name, m)
		}
	}

	fmt.Fprintf(b, "func Bind%s(server %s) *relay.Service {\n", svc.Name, svc.Name)
	fmt.Fprintf(b, "return relay.BindService(%q, server, func() []relay.Binding {\nreturn []relay.Binding{\n", svc.ID)

	for _, m := range svc.Methods {
		writeBinding(b, svc.Name, m)
	}

	b.WriteString("}\n})\n}\n\n")
}

func writeCall(b *bytes.Buffer, service string, m method) {
	fmt.Fprintf(b, "func (p %sPlan) %s(", service, m.Name)

	for i, a := range m.Args {
		if i > 0 {
			b.WriteString(", ")
		}

		fmt.Fprintf(b, "arg%d relay.Ref[%s]", i, a.Type)
	}

	fmt.Fprintf(b, ") relay.Ref[%s] {\n", m.Output)
	input := "arg0"

	if len(m.Args) > 1 {
		input = "in"
		fmt.Fprintf(b, "in := relay.Object[%s](p.builder, map[string]relay.Action{\n", m.Input)

		for i, a := range m.Args {
			fmt.Fprintf(b, "%q: arg%d,\n", a.Name, i)
		}

		b.WriteString("})\n")
	}

	fmt.Fprintf(b, "return relay.CallTask(p.builder, %s%sOperation, %s)\n}\n\n", service, m.Name, input)
}

func writeBinding(b *bytes.Buffer, service string, m method) {
	bind, scope := "relay.Bind", "relay.Call"

	if m.Atomic {
		bind, scope = "relay.BindAtomic", "relay.Transaction"
	}

	if m.Undo != "" {
		fmt.Fprintf(b, "relay.WithCompensation[%s, %s](", m.Input, m.Output)
	}

	fmt.Fprintf(b, "%s(%s%sOperation, ", bind, service, m.Name)
	if len(m.Args) == 1 {
		fmt.Fprintf(b, "server.%s)", m.Name)
	} else {
		fmt.Fprintf(b, "func(c %s, in %s) (%s, error) { return server.%s(c", scope, m.Input, m.Output, m.Name)

		for _, a := range m.Args {
			fmt.Fprintf(b, ", in.%s", firstCase(a.Name, unicode.ToUpper))
		}

		b.WriteString(") })")
	}

	if m.Undo != "" {
		fmt.Fprintf(b, ", server.%s)", m.Undo)
	}

	b.WriteString(",\n")
}

func writePlan(b *bytes.Buffer, p plan, services []service) {
	fmt.Fprintf(b, "type %sPlan struct {\nBuilder *relay.Builder\nInput relay.Ref[%s]\n", p.Name, p.Input)

	for _, svc := range services {
		fmt.Fprintf(b, "%s %sPlan\n", svc.Name, svc.Name)
	}

	b.WriteString("}\n\n")

	params := fmt.Sprintf("name, version string, build func(*%sPlan) relay.Plan[%s]", p.Name, p.Output)
	workflow := fmt.Sprintf("relay.Workflow[%s, %s]", p.Input, p.Output)
	fmt.Fprintf(b, "func Define%s(%s) (%s, error) {\n", p.Name, params, workflow)
	fmt.Fprintf(b, "if build == nil { return %s{}, relay.ErrInvalidPlan }\n", workflow)
	fmt.Fprintf(
		b,
		"return relay.Define(name, version, func(b *relay.Builder, in relay.Ref[%s]) relay.Plan[%s] {\n",
		p.Input,
		p.Output,
	)
	fmt.Fprintf(b, "return build(&%sPlan{\nBuilder: b,\nInput: in,\n", p.Name)

	for _, svc := range services {
		fmt.Fprintf(b, "%s: %sPlan{builder: b},\n", svc.Name, svc.Name)
	}

	b.WriteString("})\n})\n}\n\n")

	fmt.Fprintf(b, "func Must%s(%s) %s {\n", p.Name, params, workflow)
	fmt.Fprintf(b, "w, err := Define%s(name, version, build)\n", p.Name)
	b.WriteString("if err != nil { panic(err) }\nreturn w\n}\n\n")
}
