// Package lint contains conservative, syntax-only checks. It is not a proof
// of absence of side effects and does not replace go vet or code review.
package lint

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
)

type Diagnostic struct {
	Position token.Position
	Message  string
}

func Check(path string, source []byte) ([]Diagnostic, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, source, 0)
	if err != nil {
		return nil, err
	}

	alias := ""

	for _, i := range file.Imports {
		path, _ := strconv.Unquote(i.Path.Value)

		if path == "github.com/stremovskyy/relay" {
			alias = "relay"

			if i.Name != nil {
				alias = i.Name.Name
			}
		}
	}

	if alias == "" {
		return nil, nil
	}

	var result []Diagnostic
	report := func(n ast.Node, msg string) { result = append(result, Diagnostic{fset.Position(n.Pos()), msg}) }
	managed := func(e ast.Expr) bool {
		switch x := e.(type) {
		case *ast.IndexExpr:
			e = x.X
		case *ast.IndexListExpr:
			e = x.X
		}

		s, ok := e.(*ast.SelectorExpr)

		if !ok {
			return false
		}

		id, ok := s.X.(*ast.Ident)

		if !ok || id.Name != alias {
			return false
		}

		switch s.Sel.Name {
		case "Effect", "Local", "Await":
			return true
		}

		return false
	}

	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)

		if !ok || fn.Body == nil || fn.Type.Params == nil {
			continue
		}

		scoped := false

		for _, param := range fn.Type.Params.List {
			s, ok := param.Type.(*ast.SelectorExpr)

			if !ok {
				continue
			}

			id, ok := s.X.(*ast.Ident)

			if ok && id.Name == alias && (s.Sel.Name == "Call" || s.Sel.Name == "Transaction") {
				scoped = true
			}
		}

		if !scoped {
			continue
		}

		ast.Inspect(fn.Body, func(node ast.Node) bool {
			switch v := node.(type) {
			case *ast.GoStmt:
				report(v, "do not retain a Relay scope in an unmanaged goroutine")

			case *ast.ExprStmt:
				if call, ok := v.X.(*ast.CallExpr); ok && managed(call.Fun) {
					report(v, "managed operation error ignored")
				}

			case *ast.AssignStmt:
				if len(v.Rhs) == 1 && len(v.Lhs) > 0 {
					call, ok := v.Rhs[0].(*ast.CallExpr)
					last, ignored := v.Lhs[len(v.Lhs)-1].(*ast.Ident)

					if ok && ignored && last.Name == "_" && managed(call.Fun) {
						report(v, "managed operation error assigned to blank identifier")
					}
				}
			}

			return true
		})
	}

	return result, nil
}
