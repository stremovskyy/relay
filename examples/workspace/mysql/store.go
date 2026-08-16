// Package mysql uses only the transaction supplied by each workspace operation.
package mysql

import (
	"database/sql"
	"errors"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/workspace/contracts"
)

type Store struct{}

func (Store) CreateDraft(t relay.Transaction, draft contracts.Draft, name string) error {
	tx, err := t.SQL()
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(t.Context(), `INSERT INTO workspace_records
        (tenant,id,resource_key,owner_id,name,state) VALUES (?,?,?,?,?,'PROVISIONING')`,
		t.Call.Tenant(), draft.ID, draft.ResourceKey, draft.OwnerID, name)

	return err
}

func (Store) DiscardDraft(t relay.Transaction, draft contracts.Draft) (bool, error) {
	tx, err := t.SQL()
	if err != nil {
		return false, err
	}

	var owner, state string
	err = tx.QueryRowContext(t.Context(), "SELECT resource_key,state FROM workspace_records WHERE tenant=? AND id=? FOR UPDATE",
		t.Call.Tenant(), draft.ID).
		Scan(&owner, &state)

	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}

	if err != nil || owner != draft.ResourceKey || state != "PROVISIONING" {
		return false, err
	}

	_, err = tx.ExecContext(
		t.Context(),
		"DELETE FROM workspace_records WHERE tenant=? AND id=?",
		t.Call.Tenant(),
		draft.ID,
	)

	return err == nil, err
}

func (Store) ActivateDraft(t relay.Transaction, draft contracts.Draft, active contracts.Active) (bool, error) {
	tx, err := t.SQL()
	if err != nil {
		return false, err
	}

	result, err := tx.ExecContext(t.Context(), `UPDATE workspace_records SET state='ACTIVE',storage_id=?,index_id=?
        WHERE tenant=? AND id=? AND resource_key=? AND state='PROVISIONING'`,
		active.StorageID, active.IndexID, t.Call.Tenant(), draft.ID, draft.ResourceKey)
	if err != nil {
		return false, err
	}

	count, err := result.RowsAffected()

	return count == 1, err
}

// Resource table names are fixed by the application, never taken from a request.
type Resources struct{ table string }

func Namespaces() Resources { return Resources{table: "storage_namespaces"} }
func Indexes() Resources    { return Resources{table: "search_indexes"} }

func (r Resources) Create(t relay.Transaction, workspaceID, id string) error {
	tx, err := t.SQL()
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(
		t.Context(),
		"INSERT INTO "+r.table+" (tenant,id,workspace_id,resource_key) VALUES (?,?,?,?)",
		t.Call.Tenant(),
		id,
		workspaceID,
		id,
	)

	return err
}

func (r Resources) DeleteOwned(t relay.Transaction, id, owner string) (bool, error) {
	tx, err := t.SQL()
	if err != nil {
		return false, err
	}

	var actual string
	err = tx.QueryRowContext(t.Context(), "SELECT resource_key FROM "+r.table+" WHERE tenant=? AND id=? FOR UPDATE",
		t.Call.Tenant(), id).Scan(&actual)

	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}

	if err != nil || actual != owner {
		return false, err
	}

	_, err = tx.ExecContext(t.Context(), "DELETE FROM "+r.table+" WHERE tenant=? AND id=?", t.Call.Tenant(), id)

	return err == nil, err
}

func (Store) Notify(t relay.Transaction, id string, workspace contracts.Active, body string) error {
	tx, err := t.SQL()
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(
		t.Context(),
		"INSERT INTO workspace_notifications (tenant,id,user_id,workspace_id,body) VALUES (?,?,?,?,?)",
		t.Call.Tenant(),
		id,
		workspace.OwnerID,
		workspace.ID,
		body,
	)

	return err
}
