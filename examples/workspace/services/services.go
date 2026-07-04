// Package services registers SQL-backed workspace resources. It does not
// provision cloud buckets, deploy a search engine or submit external pushes.
package services

import (
	"database/sql"
	"errors"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/workspace/contracts"
)

type Workspaces struct{}

func (*Workspaces) Draft(c relay.Call, in contracts.Request) (contracts.Draft, error) {
	return relay.Local(c, "workspace.create", func(t relay.Transaction) (contracts.Draft, error) {
		tx, err := t.SQL()
		if err != nil {
			return contracts.Draft{}, err
		}

		id := c.OperationKey("workspace")
		_, err = tx.ExecContext(t.Context(), `INSERT INTO workspace_records
            (tenant,id,resource_key,owner_id,name,state) VALUES (?,?,?,?,?,'PROVISIONING')`, c.Tenant(), id, id, in.OwnerID, in.Name)

		return contracts.Draft{ID: id, OwnerID: in.OwnerID, ResourceKey: id}, err
	})
}

func (*Workspaces) Discard(
	c relay.Call,
	in relay.Compensation[contracts.Request, contracts.Draft],
) (relay.Unit, error) {
	return relay.Local(c, "workspace.discard", func(t relay.Transaction) (relay.Unit, error) {
		tx, err := t.SQL()
		if err != nil {
			return relay.Unit{}, err
		}

		var owner, state string
		err = tx.QueryRowContext(t.Context(), "SELECT resource_key,state FROM workspace_records WHERE tenant=? AND id=? FOR UPDATE", c.Tenant(), in.Output.ID).
			Scan(&owner, &state)

		if errors.Is(err, sql.ErrNoRows) {
			return relay.Unit{}, nil
		}

		if err != nil {
			return relay.Unit{}, err
		}

		if owner != in.Output.ResourceKey || state != "PROVISIONING" {
			return relay.Unit{}, relay.Attention("workspace_cleanup_conflict")
		}

		_, err = tx.ExecContext(
			t.Context(),
			"DELETE FROM workspace_records WHERE tenant=? AND id=?",
			c.Tenant(),
			in.Output.ID,
		)

		return relay.Unit{}, err
	})
}

func (*Workspaces) Activate(
	t relay.Transaction,
	draft contracts.Draft,
	files contracts.Space,
	index contracts.Index,
) (contracts.Active, error) {
	if draft.ID != files.WorkspaceID || draft.ID != index.WorkspaceID {
		return contracts.Active{}, relay.Reject("workspace_dependency_mismatch")
	}

	tx, err := t.SQL()
	if err != nil {
		return contracts.Active{}, err
	}

	result, err := tx.ExecContext(t.Context(), `UPDATE workspace_records SET state='ACTIVE',storage_id=?,index_id=?
        WHERE tenant=? AND id=? AND resource_key=? AND state='PROVISIONING'`, files.ID, index.ID, t.Call.Tenant(), draft.ID, draft.ResourceKey)
	if err != nil {
		return contracts.Active{}, err
	}

	count, err := result.RowsAffected()
	if err != nil {
		return contracts.Active{}, err
	}

	if count != 1 {
		return contracts.Active{}, relay.Attention("workspace_activation_conflict")
	}

	return contracts.Active{ID: draft.ID, OwnerID: draft.OwnerID, StorageID: files.ID, IndexID: index.ID}, nil
}

type Storage struct{}

func (*Storage) Allocate(c relay.Call, workspaceID string) (contracts.Space, error) {
	return relay.Local(c, "storage.allocate", func(t relay.Transaction) (contracts.Space, error) {
		tx, err := t.SQL()
		if err != nil {
			return contracts.Space{}, err
		}

		id := c.OperationKey("namespace")
		_, err = tx.ExecContext(
			t.Context(),
			"INSERT INTO storage_namespaces (tenant,id,workspace_id,resource_key) VALUES (?,?,?,?)",
			c.Tenant(),
			id,
			workspaceID,
			id,
		)

		return contracts.Space{ID: id, WorkspaceID: workspaceID, ResourceKey: id}, err
	})
}

func (*Storage) Release(c relay.Call, in relay.Compensation[string, contracts.Space]) (relay.Unit, error) {
	return relay.Local(c, "storage.release", func(t relay.Transaction) (relay.Unit, error) {
		return relay.Unit{}, deleteOwned(t, "storage_namespaces", in.Output.ID, in.Output.ResourceKey)
	})
}

type Search struct{}

func (*Search) CreateIndex(c relay.Call, workspaceID string) (contracts.Index, error) {
	return relay.Local(c, "search.register", func(t relay.Transaction) (contracts.Index, error) {
		tx, err := t.SQL()
		if err != nil {
			return contracts.Index{}, err
		}

		id := c.OperationKey("index")
		_, err = tx.ExecContext(
			t.Context(),
			"INSERT INTO search_indexes (tenant,id,workspace_id,resource_key) VALUES (?,?,?,?)",
			c.Tenant(),
			id,
			workspaceID,
			id,
		)

		return contracts.Index{ID: id, WorkspaceID: workspaceID, ResourceKey: id}, err
	})
}

func (*Search) Drop(c relay.Call, in relay.Compensation[string, contracts.Index]) (relay.Unit, error) {
	return relay.Local(c, "search.drop", func(t relay.Transaction) (relay.Unit, error) {
		return relay.Unit{}, deleteOwned(t, "search_indexes", in.Output.ID, in.Output.ResourceKey)
	})
}

// deleteOwned only accepts constant application table identifiers.
func deleteOwned(t relay.Transaction, table, id, owner string) error {
	if table != "storage_namespaces" && table != "search_indexes" {
		return relay.Attention("invalid_resource_table")
	}

	tx, err := t.SQL()
	if err != nil {
		return err
	}

	var actual string
	err = tx.QueryRowContext(t.Context(), "SELECT resource_key FROM "+table+" WHERE tenant=? AND id=? FOR UPDATE", t.Call.Tenant(), id).
		Scan(&actual)

	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}

	if err != nil {
		return err
	}

	if actual != owner {
		return relay.Attention("resource_ownership_conflict")
	}

	_, err = tx.ExecContext(t.Context(), "DELETE FROM "+table+" WHERE tenant=? AND id=?", t.Call.Tenant(), id)

	return err
}

type Notifications struct{}

func (*Notifications) Welcome(c relay.Call, in contracts.Active) (relay.Unit, error) {
	return relay.Local(c, "notification.create", func(t relay.Transaction) (relay.Unit, error) {
		tx, err := t.SQL()
		if err != nil {
			return relay.Unit{}, err
		}

		_, err = tx.ExecContext(
			t.Context(),
			"INSERT INTO workspace_notifications (tenant,id,user_id,workspace_id,body) VALUES (?,?,?,?,?)",
			c.Tenant(),
			c.OperationKey("welcome"),
			in.OwnerID,
			in.ID,
			"Workspace is ready",
		)

		return relay.Unit{}, err
	})
}
