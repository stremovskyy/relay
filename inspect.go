package relay

import (
	"context"
	"errors"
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

// LocalStep describes one step on the serving node. Its identifiers and codes are private.
type LocalStep struct {
	Node         string            `json:"node"`
	Parent       string            `json:"parent,omitempty"`
	State        string            `json:"state"`
	Compensation bool              `json:"compensation"`
	Attempt      int               `json:"attempt"`
	FencingToken uint64            `json:"fencing_token"`
	LeaseUntil   int64             `json:"lease_until,omitempty"`
	NextAt       int64             `json:"next_at,omitempty"` // Scheduled retry or wake time in Unix milliseconds.
	Code         string            `json:"code,omitempty"`
	Effects      map[string]string `json:"effects"`
}

// InspectOptions selects a zero-based range of local steps. Limit defaults
// to 32 and cannot exceed 256. Set Revision from the previous page to
// detect intervening commits. A zero revision accepts the latest record.
type InspectOptions struct {
	Offset   int
	Limit    int
	Revision uint64
}

var ErrInspectionChanged = errors.New("relay: journal changed during inspection")

// InspectedStep associates a step ID with its local execution details.
type InspectedStep struct {
	ID string `json:"id"`

	LocalStep
}

// InspectionPage contains local execution details in stable order.
// NextOffset is zero at the end. Revision is local to this service.
type InspectionPage struct {
	Status        RunStatus       `json:"status"`
	Service       string          `json:"service"`
	Revision      uint64          `json:"revision"`
	OutboxPending int             `json:"outbox_pending"`
	InboxRecords  int             `json:"inbox_records"`
	Total         int             `json:"total"`
	NextOffset    int             `json:"next_offset,omitempty"`
	Steps         []InspectedStep `json:"steps"`
}

// InspectPage reads a bounded range of local step details. Pass the previous
// revision to detect concurrent updates while paging.
func (r Run[O]) InspectPage(ctx context.Context, opts InspectOptions) (InspectionPage, error) {
	if r.node == nil {
		return InspectionPage{}, ErrInvalidRun
	}

	return r.node.InspectPage(ctx, r.Tenant, r.ID, opts)
}

// InspectPage reads only the history windows intersecting the requested range.
// Roots (including compensations) sort by step ID, followed by their items
// in input order. An offset at or past the end returns an empty page.
func (n *Node) InspectPage(ctx context.Context, tenant, id string, opts InspectOptions) (InspectionPage, error) {
	if opts.Offset < 0 || opts.Limit < 0 || opts.Limit > 256 {
		return InspectionPage{}, errors.New("relay: invalid inspection range")
	}

	if opts.Limit == 0 {
		opts.Limit = 32
	}

	s, rev, err := n.readRun(ctx, tenant, id)
	if err != nil {
		return InspectionPage{}, err
	}

	if opts.Revision != 0 && opts.Revision != rev {
		return InspectionPage{}, ErrInspectionChanged
	}

	total := s.localStepCount()
	start := min(opts.Offset, total)
	count := min(opts.Limit, total-start)
	page := InspectionPage{
		Status: s.runStatus(), Service: n.cfg.Service, Revision: rev,
		OutboxPending: len(s.Outbox), InboxRecords: len(s.Inbox), Total: total,
		Steps: make([]InspectedStep, 0, count),
	}

	if start+count < total {
		page.NextOffset = start + count
	}

	err = n.inspectRange(ctx, s, start, count, func(id string, step LocalStep) {
		page.Steps = append(page.Steps, InspectedStep{ID: id, LocalStep: step})
	})
	if err != nil {
		return InspectionPage{}, err
	}

	return page, nil
}

// Inspect returns the complete local history and the expanded step view.
func (n *Node) Inspect(ctx context.Context, tenant, id string) (Inspection, error) {
	s, _, err := n.readRun(ctx, tenant, id)
	if err != nil {
		return Inspection{}, err
	}

	count := s.localStepCount()
	view := Inspection{
		Snapshot: s.snapshot(), Service: n.cfg.Service, OutboxPending: len(s.Outbox),
		InboxRecords: len(s.Inbox), Steps: make(map[string]LocalStep, count),
	}
	view.Snapshot.Result = nil
	err = n.inspectRange(ctx, s, 0, count, func(id string, step LocalStep) { view.Steps[id] = step })
	if err != nil {
		return Inspection{}, err
	}

	return view, nil
}

func (s *runState) localStepCount() int {
	count := len(s.Tasks)

	for _, t := range s.Tasks {
		if t.Pages != nil {
			count += t.Pages.Progress.Total - len(t.Children)
		}
	}

	return count
}

func (n *Node) inspectRange(ctx context.Context, s *runState, offset, count int, visit func(string, LocalStep)) error {
	key := n.key(s.Tenant, s.ID)
	read := func(id uint64) ([]byte, error) { return n.cfg.Store.ReadPage(ctx, key, id) }

	for _, id := range sortedTasks(s) {
		if count == 0 {
			break
		}

		t := s.Tasks[id]

		if t.Parent != "" {
			continue
		}

		items := len(t.Children)
		done := 0

		if t.Pages != nil {
			items = t.Pages.Progress.Total
			done = t.Pages.Progress.Done
		}

		if offset > items {
			offset -= items + 1
			continue
		}

		if offset == 0 {
			visit(id, inspectStep(t))
			count--
		} else {
			offset--
		}

		var page archivedPage

		for i := offset; i < items && count > 0; i++ {
			if err := ctx.Err(); err != nil {
				return err
			}

			switch {
			case t.parts != nil:
				child, err := n.inspectPart(ctx, s, t, i, offset, &page)
				if err != nil {
					return err
				}

				visit(itemID(t.ID, i), child)

			case i < done:
				if i == offset || i%eachWindow == 0 {
					if err := n.readHistory(read, t, i/eachWindow, &page); err != nil {
						return err
					}
				}

				child := page.taskAt(t, i%eachWindow)
				visit(child.ID, inspectStep(child))

			case i-done < len(t.Children):
				child := t.Children[i-done]
				visit(child, inspectStep(s.Tasks[child]))

			default:
				st := t.Pages.Progress.status(i, t.After, t.Phase.terminal())
				visit(
					itemID(id, i),
					LocalStep{Node: t.Node, Parent: id, State: st.State, Code: st.Code, Effects: map[string]string{}},
				)
			}

			count--
		}

		offset = 0
	}

	return nil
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

	if t.Phase == retrying {
		step.NextAt = t.NextAt
	}

	if t.Problem != nil {
		step.Code = t.Problem.Code
	}

	for name, e := range t.Effects {
		step.Effects[name] = e.Phase
	}

	return step
}
