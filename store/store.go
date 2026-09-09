// Package store defines the persistence boundary used by Relay.
package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

var (
	ErrNotFound        = errors.New("relay/store: not found")
	ErrConflict        = errors.New("relay/store: concurrent modification")
	ErrNoSQL           = errors.New("relay/store: SQL transaction unavailable")
	ErrIdentityChanged = errors.New("relay/store: record identity is immutable")
)

// Key isolates application environments, services, tenants, and runs.
type Key struct {
	Namespace string `json:"namespace"`
	Service   string `json:"service"`
	Tenant    string `json:"tenant"`
	Run       string `json:"run"`
}

// Record is opaque to adapters. WakeAt is an index, not the authoritative state.
type Record struct {
	Key       Key    `json:"key"`
	PageCount uint64 `json:"page_count,omitempty"`
	Revision  uint64 `json:"revision"`
	WakeAt    int64  `json:"wake_at"`
	Data      []byte `json:"data"`
}

// Transaction groups journal updates and application SQL. A store must
// invoke the update callback at most once because it can write business rows.
type Transaction interface {
	Record() *Record
	// Pages are immutable, numbered from 1 and scoped to this record.
	// Appends commit together with the record and any application SQL.
	AppendPage([]byte) uint64
	ReadPage(uint64) ([]byte, error)
	Now() time.Time
	SQL() (*sql.Tx, error)
}

// Store serializes updates to a run and uses the same clock for due work and leases.
type Store interface {
	Get(context.Context, Key) (Record, error)
	ReadPage(context.Context, Key, uint64) ([]byte, error)
	// Update locks a record, creating an empty one if necessary. Record changes
	// and SQL work made through Transaction.SQL commit or roll back together.
	Update(context.Context, Key, func(Transaction) error) error
	// Due uses the store's clock, also used by Transaction.Now for leases.
	Due(context.Context, string, string, int) ([]Key, error)
}

// PrefixReader lets status queries fetch metadata and at most limit bytes
// from the start of Data. The returned record may be incomplete and must
// never be used in an update. Stores without this optimization use Get.
type PrefixReader interface {
	GetPrefix(context.Context, Key, int) (Record, error)
}

// ChangeReader optionally allows Wait to poll without copying an unchanged
// record. GetIfChanged returns the current metadata with nil Data on a match.
// A missing record still returns ErrNotFound.
type ChangeReader interface {
	Store

	GetIfChanged(context.Context, Key, uint64) (Record, error)
}

// Idle is safely representable by SQLite, PostgreSQL, MySQL, and Go int64.
const Idle int64 = 1 << 62
