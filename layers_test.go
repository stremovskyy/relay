package relay_test

import (
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Check production imports without building the optional adapter modules.
// Tests and application entry points deliberately wire concrete dependencies.
func TestLayerImports(t *testing.T) {
	const root = "github.com/stremovskyy/relay/"
	check := func(pattern string, forbidden ...string) {
		t.Helper()
		paths, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}

		for _, path := range paths {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}

			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatal(err)
			}

			for _, spec := range file.Imports {
				name, err := strconv.Unquote(spec.Path.Value)
				if err != nil {
					t.Fatal(err)
				}

				for _, prefix := range forbidden {
					if name == prefix || strings.HasPrefix(name, prefix+"/") {
						t.Errorf("%s imports %s across layers", path, name)
					}
				}
			}
		}
	}

	check(
		"*.go",
		root+"adapters",
		root+"examples",
		root+"transport",
		root+"store/file",
		root+"store/memory",
		root+"store/sqlstore",
	)
	check("adapters/*/*.go", root+"examples")
	check("adapters/sql/*.go", root+"store")
	infra := []string{
		"database/sql",
		"net/http",
		"os",
		root + "adapters",
		root + "store",
		root + "examples/internal",
		root + "examples/payment/gateway",
		root + "examples/workspace/mysql",
	}
	check("examples/*/services/*.go", infra...)
	check("examples/*/contracts/*.go", infra...)
}
