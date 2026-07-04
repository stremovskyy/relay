package contracts

import "github.com/stremovskyy/relay"

var Creation = MustCreate("workspace", "v2", func(p *CreatePlan) relay.Plan[Active] {
	draft := p.Workspaces.Draft(p.Input)
	files := p.Storage.Allocate(draft.ID())
	index := p.Search.CreateIndex(draft.ID())
	ready := p.Workspaces.Activate(draft, files, index)

	return relay.Plan[Active]{
		Result:       ready,
		AfterSuccess: []relay.Action{p.Notifications.Welcome(ready)},
		OnFailure:    relay.Compensate,
	}
})
