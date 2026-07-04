// Package contracts defines SQL-backed workspace registration operations.
package contracts

import (
	"errors"

	"github.com/stremovskyy/relay"
)

//go:generate go run github.com/stremovskyy/relay/cmd/relaygen -file contracts.go -out relay_gen.go
//relay:plan Create Request Active

//relay:service workspaces
type Workspaces interface {
	//relay:undo Discard
	Draft(relay.Call, Request) (Draft, error)
	Discard(relay.Call, relay.Compensation[Request, Draft]) (relay.Unit, error)
	// Activate publishes ACTIVE in the same SQL transaction as workflow completion.
	Activate(call relay.Transaction, draft Draft, files Space, index Index) (Active, error)
}

//relay:service storage
type Storage interface {
	//relay:undo Release
	Allocate(relay.Call, string) (Space, error)
	Release(relay.Call, relay.Compensation[string, Space]) (relay.Unit, error)
}

//relay:service search
type Search interface {
	//relay:undo Drop
	CreateIndex(relay.Call, string) (Index, error)
	Drop(relay.Call, relay.Compensation[string, Index]) (relay.Unit, error)
}

//relay:service notifications
type Notifications interface {
	Welcome(relay.Call, Active) (relay.Unit, error)
}

type Request struct {
	Name    string `json:"name"`
	OwnerID string `json:"owner_id"`
}

func (r Request) Validate() error {
	if r.Name == "" || r.OwnerID == "" {
		return errors.New("name and owner are required")
	}

	return nil
}

type Draft struct {
	ID          string `json:"id"`
	OwnerID     string `json:"owner_id"`
	ResourceKey string `json:"resource_key"`
}
type Space struct {
	ID          string `json:"id"`
	WorkspaceID string `json:"workspace_id"`
	ResourceKey string `json:"resource_key"`
}
type Index struct {
	ID          string `json:"id"`
	WorkspaceID string `json:"workspace_id"`
	ResourceKey string `json:"resource_key"`
}
type Active struct {
	ID        string `json:"id"`
	OwnerID   string `json:"owner_id"`
	StorageID string `json:"storage_id"`
	IndexID   string `json:"index_id"`
}

func (a Active) Validate() error {
	if a.ID == "" || a.StorageID == "" || a.IndexID == "" {
		return errors.New("workspace not ready")
	}

	return nil
}
