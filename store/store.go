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

// DueUpdater is an optional scheduler fast path. It behaves like Update
// for due runs. Missing, rescheduled or locked runs may be skipped without
// calling fn or returning an error. A later Due scan will retry pending work.
type DueUpdater interface {
	UpdateDue(context.Context, Key, func(Transaction) error) error
}

// Change updates one existing record in a batch. Apply runs at most once,
// without access to application SQL. Err reports an individual rejection.
type Change struct {
	Key Key

	Apply func(Transaction) error

	Err error
}

// BatchUpdater groups independent journal writes for distinct runs of one
// tenant and service. A missing run gets ErrNotFound. A callback error skips
// that change including its pages. A caller may acknowledge a change only
// when both UpdateBatch and that change succeeded. A batch error can mean
// an uncertain commit. There is no cross-run atomicity guarantee.
type BatchUpdater interface {
	UpdateBatch(context.Context, []Change) error
}

// RunCursor identifies the last record read within a namespace and service.
type RunCursor struct{ Tenant, ID string }

// RunScan bounds both the number and size of journal reads.
type RunScan struct {
	Namespace, Service, Tenant string
	After                      RunCursor
	Limit, Prefix              int
}

// RunScanner lists record prefixes ordered by tenant and run ID. An empty
// tenant selects the entire service. Pages are independent reads.
type RunScanner interface {
	ScanRuns(context.Context, RunScan) ([]Record, error)
}

// PagePruner is an optional transaction capability for retiring a whole
// run. A pruned record must never reference or append another page.
type PagePruner interface{ DiscardPages() }

// TenantSlots serializes admission across replicas in the same journal
// transaction as the task. Each entry maps a fenced owner to lease expiry
// in Unix milliseconds. The callback must not retain the map.
type TenantSlots interface {
	UpdateSlots(context.Context, Transaction, func(map[string]int64) error) error
}

// DueCursor orders due entries by wake time, run and tenant. The zero value
// starts a new sweep.
type DueCursor struct {
	WakeAt      int64
	Run, Tenant string
}

// DuePager reads the next page strictly after the cursor. Stores without
// this optimization use progressively larger prefixes of Store.Due.
type DuePager interface {
	DuePage(context.Context, string, string, DueCursor, int) ([]Key, DueCursor, error)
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
