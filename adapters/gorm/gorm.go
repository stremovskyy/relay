// Package gorm joins business queries to Relay's EXACT database/sql transaction.
// It never wraps a remote HTTP call in a database transaction.
package gorm

import (
	"errors"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store/sqlstore"
	orm "gorm.io/gorm"
)

func Store(db *orm.DB) (*sqlstore.Store, error) {
	if db == nil {
		return nil, errors.New("relay/gorm: nil DB")
	}

	native, err := db.DB()
	if err != nil {
		return nil, err
	}

	return sqlstore.New(native, sqlstore.Dialect(db.Dialector.Name()))
}

// In must be called with a base GORM handle for the SAME database as the Relay
// store. Do not call Commit/Rollback/Transaction or retain the returned session.
func In(tx relay.Transaction, base *orm.DB) (*orm.DB, error) {
	if base == nil {
		return nil, errors.New("relay/gorm: nil DB")
	}

	native, err := tx.SQL()
	if err != nil {
		return nil, err
	}

	// A non-nil Context makes GORM clone Statement, including its settings.
	// Copying it by value would also copy a live sync.Map.
	db := base.Session(&orm.Session{
		NewDB: true, Context: tx.Context(),
		SkipDefaultTransaction: true, DisableNestedTransaction: true,
	})
	db.Statement.ConnPool = native
	db.Config.ConnPool = native

	return db, nil
}

func Local[O any](call relay.Call, name string, base *orm.DB, fn func(*orm.DB) (O, error)) (O, error) {
	return relay.Local(call, name, func(tx relay.Transaction) (O, error) {
		db, err := In(tx, base)
		if err != nil {
			var zero O

			return zero, err
		}

		return fn(db)
	})
}
