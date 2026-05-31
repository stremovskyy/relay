package relay

import (
	"context"
)

// Inspection exposes local execution diagnostics without business payloads,
// external responses, idempotency request values, or signing material.
type Inspection struct {
	Snapshot      Snapshot             `json:"snapshot"`
	Service       string               `json:"service"`
	OutboxPending int                  `json:"outbox_pending"`
	InboxRecords  int                  `json:"inbox_records"`
	Steps         map[string]LocalStep `json:"local_steps"`
}
type LocalStep struct {
	Node         string            `json:"node"`
	Parent       string            `json:"parent,omitempty"`
	State        string            `json:"state"`
	Compensation bool              `json:"compensation"`
	Attempt      int               `json:"attempt"`
	FencingToken uint64            `json:"fencing_token"`
	LeaseUntil   int64             `json:"lease_until,omitempty"`
	Code         string            `json:"code,omitempty"`
	Effects      map[string]string `json:"effects"`
}

func (n *Node) Inspect(ctx context.Context, tenant, id string) (Inspection, error) {
	row, err := n.cfg.Store.Get(ctx, n.key(tenant, id))
	if err != nil {
		return Inspection{}, err
	}

	s, err := n.decodeState(row)
	if err != nil {
		return Inspection{}, err
	}

	count := len(s.Tasks)

	for _, t := range s.Tasks {
		if t.Pages != nil {
			count += t.Pages.Progress.Total - len(t.Children)
		}
	}

	view := Inspection{
		Snapshot:      s.snapshot(),
		Service:       n.cfg.Service,
		OutboxPending: len(s.Outbox),
		InboxRecords:  len(s.Inbox),
		Steps:         make(map[string]LocalStep, count),
	}
	// The result belongs to the business API, not diagnostics.
	view.Snapshot.Result = nil

	for id, t := range s.Tasks {
		view.Steps[id] = inspectStep(t)
	}

	// Project diagnostics as we go. Archived inputs and outputs can be
	// released after each page, even on very large collections.
	read := func(id uint64) ([]byte, error) { return n.cfg.Store.ReadPage(ctx, row.Key, id) }

	for _, spec := range s.Manifest.Nodes {
		t := s.Tasks[spec.ID]

		if t == nil || t.Pages == nil {
			continue
		}

		var page archivedPage

		for i := range t.Pages.pageCount() {
			if err := n.readHistory(read, t, i, &page); err != nil {
				return Inspection{}, err
			}

			for j := range len(page.Outputs) + len(page.tasks) {
				child := page.taskAt(t, j)
				view.Steps[child.ID] = inspectStep(child)
			}
		}

		for i := t.Pages.Progress.Done + len(t.Children); i < t.Pages.Progress.Total; i++ {
			id := itemID(t.ID, i)
			st := t.Pages.Progress.status(i, t.After, t.Phase.terminal())
			view.Steps[id] = LocalStep{
				Node: t.Node, Parent: t.ID, State: st.State, Code: st.Code, Effects: map[string]string{},
			}
		}
	}

	return view, nil
}

func inspectStep(t *taskState) LocalStep {
	step := LocalStep{
		Node:         t.Node,
		Parent:       t.Parent,
		State:        string(t.Phase),
		Compensation: t.Undo,
		Attempt:      t.Attempt,
		FencingToken: t.Token,
		LeaseUntil:   t.LeaseUntil,
		Effects:      map[string]string{},
	}

	if t.Problem != nil {
		step.Code = t.Problem.Code
	}

	for name, e := range t.Effects {
		step.Effects[name] = e.Phase
	}

	return step
}
