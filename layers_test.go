package relay_test

import (
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// Tests and application entry points can import concrete adapters.
func TestLayerImports(t *testing.T) {
	const root = "github.com/stremovskyy/relay/"
	checkImports := func(pattern string, forbidden func(string) bool) {
		t.Helper()
		paths, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}

		if len(paths) == 0 {
			t.Fatalf("no files match %s", pattern)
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

				if forbidden(name) {
					t.Errorf("%s imports %s across layers", path, name)
				}
			}
		}
	}

	check := func(pattern string, forbidden ...string) {
		t.Helper()
		checkImports(pattern, func(name string) bool {
			for _, prefix := range forbidden {
				if name == prefix || strings.HasPrefix(name, prefix+"/") {
					return true
				}
			}

			return false
		})
	}

	// Computations can use the standard library and their own data types.
	// Keep Relay policies, storage and broker dependencies in adapters.
	domain := func(pattern string, allowed ...string) {
		t.Helper()
		checkImports("examples/"+pattern, func(name string) bool {
			first, _, _ := strings.Cut(name, "/")

			return strings.Contains(first, ".") && !slices.Contains(allowed, name)
		})
	}
	const genesis = root + "examples/genesis"
	const prism = root + "examples/prism"
	domain("quickstart/math.go")
	domain("distributed/square/math.go")
	domain("distributed/sum/math.go")
	domain("genesis/*.go", genesis+"/model")
	domain("genesis/model/*.go")
	domain("genesis/caller/frame.go", genesis, genesis+"/model")
	domain("prism/*.go")
	domain("prism/algebra/*.go", prism)
	domain("prism/optics/*.go", prism)
	domain("virtualcpu/machine/*.go", root+"examples/virtualcpu/assembler")
	domain("virtualcpu/assembler/*.go")
	domain("genesis/snapshots/*.go", genesis, genesis+"/model", "github.com/redis/go-redis/v9")
	domain("genesis/caller/world.go", genesis, genesis+"/model")
	domain("prism/caller/render.go", prism)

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
	check("examples/quickstart/*.go", "flag", root+"examples")
	check(
		"examples/distributed/contracts/*.go",
		root+"examples", root+"adapters", root+"store", root+"security",
		"github.com/hibiken/asynq", "github.com/redis/go-redis", "github.com/go-sql-driver/mysql",
	)
	check(
		"examples/distributed/*/main.go",
		root+"examples/genesis",
		root+"store", root+"adapters", root+"security",
		"github.com/hibiken/asynq", "github.com/redis/go-redis", "github.com/go-sql-driver/mysql",
	)
	check("examples/infra/worker/*.go", root+"examples")
	check("examples/genesis/*/*.go", root+"examples/distributed", root+"adapters", root+"store", root+"security")
}
