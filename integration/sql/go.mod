module github.com/stremovskyy/relay/integration/sql

go 1.26.0

require (
	github.com/go-sql-driver/mysql v1.10.1
	github.com/jackc/pgx/v5 v5.11.0
	github.com/stremovskyy/relay v0.1.0-rc.3
	github.com/stremovskyy/relay/adapters/sql v0.1.0-rc.3
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	golang.org/x/sync v0.22.0 // indirect
	golang.org/x/text v0.41.0 // indirect
)

replace github.com/stremovskyy/relay => ../..

replace github.com/stremovskyy/relay/adapters/sql => ../../adapters/sql
