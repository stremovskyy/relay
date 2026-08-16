// Package services defines workspace operations and their persistence contracts.
package services

import (
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/workspace/contracts"
)

type WorkspaceStore interface {
	CreateDraft(relay.Transaction, contracts.Draft, string) error
	DiscardDraft(relay.Transaction, contracts.Draft) (bool, error)
	ActivateDraft(relay.Transaction, contracts.Draft, contracts.Active) (bool, error)
}

type Workspaces struct{ Store WorkspaceStore }

func (s *Workspaces) Draft(c relay.Call, in contracts.Request) (contracts.Draft, error) {
	return relay.Local(c, "workspace.create", func(t relay.Transaction) (contracts.Draft, error) {
		id := c.OperationKey("workspace")
		draft := contracts.Draft{ID: id, OwnerID: in.OwnerID, ResourceKey: id}

		return draft, s.Store.CreateDraft(t, draft, in.Name)
	})
}

func (s *Workspaces) Discard(
	c relay.Call,
	in relay.Compensation[contracts.Request, contracts.Draft],
) (relay.Unit, error) {
	return relay.Local(c, "workspace.discard", func(t relay.Transaction) (relay.Unit, error) {
		ok, err := s.Store.DiscardDraft(t, in.Output)

		if err == nil && !ok {
			return relay.Unit{}, relay.Attention("workspace_cleanup_conflict")
		}

		return relay.Unit{}, err
	})
}

func (s *Workspaces) Activate(
	t relay.Transaction,
	draft contracts.Draft,
	files contracts.Space,
	index contracts.Index,
) (contracts.Active, error) {
	if draft.ID != files.WorkspaceID || draft.ID != index.WorkspaceID {
		return contracts.Active{}, relay.Reject("workspace_dependency_mismatch")
	}

	active := contracts.Active{ID: draft.ID, OwnerID: draft.OwnerID, StorageID: files.ID, IndexID: index.ID}
	ok, err := s.Store.ActivateDraft(t, draft, active)
	if err != nil {
		return contracts.Active{}, err
	}

	if !ok {
		return contracts.Active{}, relay.Attention("workspace_activation_conflict")
	}

	return active, nil
}

type ResourceStore interface {
	Create(t relay.Transaction, workspaceID, id string) error
	// DeleteOwned succeeds if already absent and returns false on an ownership conflict.
	DeleteOwned(t relay.Transaction, id, owner string) (bool, error)
}

type Storage struct{ Store ResourceStore }

func (s *Storage) Allocate(c relay.Call, workspaceID string) (contracts.Space, error) {
	return relay.Local(c, "storage.allocate", func(t relay.Transaction) (contracts.Space, error) {
		id := c.OperationKey("namespace")
		space := contracts.Space{ID: id, WorkspaceID: workspaceID, ResourceKey: id}

		return space, s.Store.Create(t, workspaceID, id)
	})
}

func (s *Storage) Release(c relay.Call, in relay.Compensation[string, contracts.Space]) (relay.Unit, error) {
	return deleteOwned(c, "storage.release", s.Store, in.Output.ID, in.Output.ResourceKey)
}

type Search struct{ Store ResourceStore }

func (s *Search) CreateIndex(c relay.Call, workspaceID string) (contracts.Index, error) {
	return relay.Local(c, "search.register", func(t relay.Transaction) (contracts.Index, error) {
		id := c.OperationKey("index")
		index := contracts.Index{ID: id, WorkspaceID: workspaceID, ResourceKey: id}

		return index, s.Store.Create(t, workspaceID, id)
	})
}

func (s *Search) Drop(c relay.Call, in relay.Compensation[string, contracts.Index]) (relay.Unit, error) {
	return deleteOwned(c, "search.drop", s.Store, in.Output.ID, in.Output.ResourceKey)
}

func deleteOwned(c relay.Call, step string, store ResourceStore, id, owner string) (relay.Unit, error) {
	return relay.Local(c, step, func(t relay.Transaction) (relay.Unit, error) {
		ok, err := store.DeleteOwned(t, id, owner)

		if err == nil && !ok {
			return relay.Unit{}, relay.Attention("resource_ownership_conflict")
		}

		return relay.Unit{}, err
	})
}

type NotificationStore interface {
	Notify(t relay.Transaction, id string, workspace contracts.Active, body string) error
}

type Notifications struct{ Store NotificationStore }

func (s *Notifications) Welcome(c relay.Call, in contracts.Active) (relay.Unit, error) {
	return relay.Local(c, "notification.create", func(t relay.Transaction) (relay.Unit, error) {
		return relay.Unit{}, s.Store.Notify(t, c.OperationKey("welcome"), in, "Workspace is ready")
	})
}
