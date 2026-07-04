// Command setup creates the example tables in a disposable MySQL database.
// Run from the examples directory through make setup or make setup-existing.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stremovskyy/relay/examples/internal/env"
)

func main() {
	if err := setup(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func setup() error {
	if _, err := env.Load(os.Getenv("RELAY_ENV_FILE")); err != nil {
		return err
	}

	if err := env.Require("MYSQL_DSN"); err != nil {
		return err
	}

	cfg, err := mysql.ParseDSN(os.Getenv("MYSQL_DSN"))

	if err != nil || cfg.DBName == "" {
		return errors.New("MYSQL_DSN must specify a disposable MySQL database")
	}

	// Only this setup connection executes the checked-in SQL files.
	cfg.MultiStatements = true
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return errors.New("invalid MYSQL_DSN")
	}

	db := sql.OpenDB(connector)
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for _, path := range []string{"../store/sqlstore/schema/mysql.sql", "workspace/schema.sql"} {
		ddl, err := os.ReadFile(path)
		if err != nil {
			return err
		}

		if _, err := db.ExecContext(ctx, string(ddl)); err != nil {
			return fmt.Errorf("creating tables from %s: %w", path, err)
		}
	}

	return nil
}
