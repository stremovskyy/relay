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

	for _, spec := range s.Manifest.Nodes {
		t := s.Tasks[spec.ID]

		if t == nil || t.Pages == nil {
			continue
		}

		for i := range t.Pages.pageCount() {
			tasks, err := n.history(
				func(id uint64) ([]byte, error) { return n.cfg.Store.ReadPage(ctx, row.Key, id) },
				t,
				i,
				nil,
			)
			if err != nil {
				return Inspection{}, err
			}

			for j := range tasks {
				s.Tasks[tasks[j].ID] = &tasks[j]
			}
		}

		for i := t.Pages.Progress.Done + len(t.Children); i < t.Pages.Progress.Total; i++ {
			id := itemID(t.ID, i)
			st := t.Pages.Progress.status(i, t.After, t.Phase.terminal())
			child := &taskState{ID: id, Parent: t.ID, Node: t.Node, Phase: phase(st.State)}

			if st.Code != "" {
				child.Problem = &Failure{Code: st.Code}
			}

			s.Tasks[id] = child
		}
	}

	view := Inspection{
		Snapshot:      s.snapshot(),
		Service:       n.cfg.Service,
		OutboxPending: len(s.Outbox),
		InboxRecords:  len(s.Inbox),
		Steps:         map[string]LocalStep{},
	}
	// The result belongs to the business API, not diagnostics.
	view.Snapshot.Result = nil

	for id, t := range s.Tasks {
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

		view.Steps[id] = step
	}

	return view, nil
}
