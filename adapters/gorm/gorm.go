// Package gorm runs GORM queries in the journal's database/sql transaction.
package gorm

import (
	"errors"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store/sqlstore"
	orm "gorm.io/gorm"
)

// Store opens a Relay journal on the writer pool used by db. The caller owns the pool.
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

// In binds a GORM session to the journal transaction. The base handle must
// use the journal database. Use the session only inside the callback and
// let Relay commit or roll back.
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

// Local checkpoints the result of fn with its GORM writes in the journal transaction.
// Use a base handle for the journal database. Return database errors from fn.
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
