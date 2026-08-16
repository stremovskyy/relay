package services

import (
	"errors"
	"testing"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/workspace/contracts"
)

type draftStore struct {
	WorkspaceStore

	updated bool
	err     error
	saved   contracts.Active
}

func (s *draftStore) ActivateDraft(_ relay.Transaction, _ contracts.Draft, active contracts.Active) (bool, error) {
	s.saved = active

	return s.updated, s.err
}

func TestActivate(t *testing.T) {
	draft := contracts.Draft{ID: "workspace", OwnerID: "owner"}
	files := contracts.Space{ID: "space", WorkspaceID: draft.ID}
	index := contracts.Index{ID: "index", WorkspaceID: draft.ID}
	want := contracts.Active{ID: draft.ID, OwnerID: draft.OwnerID, StorageID: files.ID, IndexID: index.ID}
	db := &draftStore{}
	s := Workspaces{Store: db}
	tx := relay.Transaction{}

	wrong := index
	wrong.WorkspaceID = "another"
	_, err := s.Activate(tx, draft, files, wrong)
	var failure *relay.Failure

	if !errors.As(err, &failure) || failure.Kind != relay.Rejected || failure.Code != "workspace_dependency_mismatch" ||
		db.saved != (contracts.Active{}) {
		t.Fatalf("mismatched dependencies: saved=%+v, err=%v", db.saved, err)
	}

	_, err = s.Activate(tx, draft, files, index)

	if !errors.As(err, &failure) || failure.Kind != relay.NeedsAttention ||
		failure.Code != "workspace_activation_conflict" {
		t.Fatalf("ownership conflict: %v", err)
	}

	db.err = errors.New("write failed")

	if _, err = s.Activate(tx, draft, files, index); !errors.Is(err, db.err) {
		t.Fatalf("lost cause: %v", err)
	}

	db.updated, db.err = true, nil
	active, err := s.Activate(tx, draft, files, index)

	if err != nil || active != want || db.saved != want {
		t.Fatalf("active=%+v saved=%+v err=%v", active, db.saved, err)
	}
}
