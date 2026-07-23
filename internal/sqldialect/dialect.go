// Package sqldialect names SQL dialects shared by independent SQL adapters.
package sqldialect

type Dialect string

const (
	MySQL      Dialect = "mysql"
	PostgreSQL Dialect = "postgres"
	SQLite     Dialect = "sqlite"
)
