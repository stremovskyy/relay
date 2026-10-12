package sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// Retry only known connection, writer transition and transaction failures.
// Schema, permission and unknown errors must reach the Serve supervisor.
func transient(err error) bool {
	var state interface{ SQLState() string }
	var my *mysqldriver.MySQLError
	var conn *net.OpError

	switch {
	case errors.As(err, &state):
		code := state.SQLState()

		return strings.HasPrefix(code, "08") || code == "40001" || code == "40P01" || code == "55P03" ||
			code == "57P01" || code == "57P02" || code == "57P03" || code == "53300" || code == "25006"

	case errors.As(err, &my):
		switch my.Number {
		case 1040, 1053, 1158, 1159, 1160, 1161, 1205, 1213, 2006, 2013:
			return true
		}

		return false

	default:
		return errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) ||
			errors.Is(err, mysqldriver.ErrInvalidConn) ||
			errors.Is(err, io.EOF) ||
			errors.Is(err, io.ErrUnexpectedEOF) ||
			errors.Is(err, context.DeadlineExceeded) ||
			errors.As(err, &conn)
	}
}
