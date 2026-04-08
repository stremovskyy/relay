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
