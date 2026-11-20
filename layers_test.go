package relay_test

import (
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Tests and application entry points can import concrete adapters.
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
	check(
		"examples/genesis/*.go",
		root+"examples/infra",
		root+"examples/distributed",
		root+"examples/genesis/snapshots",
		"github.com/redis/go-redis",
	)
	check("examples/genesis/model/*.go", "github.com/stremovskyy/relay", "github.com/redis/go-redis")
	check("examples/genesis/*/*.go", root+"examples/distributed", root+"adapters", root+"store", root+"security")
}
