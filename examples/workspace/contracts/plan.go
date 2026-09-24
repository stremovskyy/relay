package contracts

import "github.com/stremovskyy/relay"

var Creation = MustCreate("workspace", "v2", func(p *CreatePlan) relay.Plan[Active] {
	draft := p.Workspaces.Draft(p.Input)
	id := relay.Field[Draft, string](draft, "id")
	files := p.Storage.Allocate(id)
	index := p.Search.CreateIndex(id)
	ready := p.Workspaces.Activate(draft, files, index)

	return relay.Plan[Active]{
		Result:       ready,
		AfterSuccess: []relay.Action{p.Notifications.Welcome(ready)},
		OnFailure:    relay.Compensate,
	}
})
