package storetest

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"
)

// CreateSchema loads the journal DDL in a disposable test database.
// The schema files contain only simple CREATE TABLE and CREATE INDEX statements.
func CreateSchema(t testing.TB, ctx context.Context, db *sql.DB, path string) {
	t.Helper()
	ddl, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	for _, statement := range strings.Split(string(ddl), ";") {
		if strings.TrimSpace(statement) == "" {
			continue
		}

		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
	}
}
