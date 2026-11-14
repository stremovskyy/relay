package relay

import (
	"encoding/json"
	"errors"

	"github.com/stremovskyy/relay/store"
)

func (n *Node) stopOnFailure(s *runState, now int64) bool {
	c := s.Control

	if c == nil || (c.Decision != "" && c.Decision != "committing") {
		return false
	}

	for _, o := range c.Global {
		if !o.After && (o.Phase == rejected || o.Phase == skipped) {
			n.stop(s, "failed", now)

			return true
		}
	}

	return false
}

// A terminal reply for each dispatched operation is the caller's proof
// that no further business attempts can start before compensation.
func (n *Node) advanceRecovery(s *runState, now int64) (bool, error) {
	changed := false

	if s.Control.Decision == "stopping" {
		for _, spec := range s.Manifest.Nodes {
			if !spec.After && !s.Tasks[spec.ID].Phase.terminal() {
				return false, nil
			}
		}

		n.prepareRecovery(s)
		changed = true
	}

	if c := s.Control; c.Decision == "recovering" && !c.UndoSent {
		if err := n.scheduleUndo(s, now); err != nil {
			return false, err
		}

		changed = true
	}

	return changed, nil
}

func (n *Node) stop(s *runState, reason string, now int64) {
	c := s.Control

	if c == nil || c.Decision == "stopping" || c.Decision == "recovering" || c.FinalStatus.Terminal() {
		return
	}

	c.Decision = "stopping"
	c.Reason = reason
	c.FinalStatus = ""
	c.Problem = ""
	s.Stopping = true
	s.StopReason = reason

	sent := map[string]bool{}

	for _, spec := range s.Manifest.Nodes {
		service := spec.Operation.Service
		task := s.Tasks[spec.ID]

		if task.Command != "" && !task.Phase.terminal() && !sent[service] {
			n.enqueue(s, service, "stop", now, func(m *message) { m.Reason = reason })
			sent[service] = true
		}
	}
}

func (n *Node) prepareRecovery(s *runState) {
	c := s.Control
	c.Decision = "settled"
	successes := []outcome{}

	for i := len(s.Manifest.Nodes) - 1; i >= 0; i-- {
		spec := s.Manifest.Nodes[i]

		if spec.After || spec.Operation.ReadOnly {
			continue
		}

		o, ok := c.Global[spec.ID]

		if !ok {
			c.FinalStatus = RequiresAttention
			c.Problem = "missing_quiescence_proof"

			return
		}

		if spec.Each {
			if g := o.Items; g != nil {
				for j := g.Done - 1; j >= 0; j-- {
					if g.status(j, false, true).State == string(success) {
						successes = append(successes, outcome{Node: spec.ID, Step: itemID(spec.ID, j)})
					}
				}
			}

			for j := len(o.Children) - 1; j >= 0; j-- {
				child := o.Children[j]

				if child.Phase == success {
					successes = append(successes, child)
				}
			}
		} else if o.Phase == success {
			successes = append(successes, o)
		}
	}

	if len(successes) == 0 {
		if c.Reason == "cancelled" {
			c.FinalStatus = Cancelled
		} else {
			c.FinalStatus = Failed
		}

		return
	}

	if s.Manifest.Recovery != Compensate {
		c.FinalStatus = RequiresAttention
		c.Problem = "partial_effects_require_business_recovery"

		return
	}

	for _, o := range successes {
		spec, _ := s.Manifest.node(o.Node)

		if !spec.Operation.Reversible {
			c.FinalStatus = RequiresAttention
			c.Problem = "non_compensatable_success"

			return
		}
	}

	for _, o := range successes {
		c.Undos = append(
			c.Undos,
			undoCommand{Node: o.Node, Step: o.Step, Reason: c.Reason},
		)
	}

	c.Decision = "recovering"
	c.UndoIndex = 0
	c.UndoSent = false
}

func (n *Node) scheduleUndo(s *runState, now int64) error {
	c := s.Control

	if c.UndoIndex >= len(c.Undos) {
		c.Decision = "settled"
		c.FinalStatus = Compensated
		c.Problem = ""

		return nil
	}

	u := c.Undos[c.UndoIndex]
	spec, _ := s.Manifest.node(u.Node)
	c.UndoSent = true

	if spec.Operation.Service == n.cfg.Service {
		return n.acceptUndo(s, u, now)
	}

	n.enqueue(s, spec.Operation.Service, "undo", now, func(m *message) {
		m.Undo = &u
	})

	return nil
}

func (n *Node) acceptUndo(s *runState, u undoCommand, now int64) error {
	original, err := n.findItem(s, u.Step)

	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}

	if original == nil || original.Node != u.Node || original.Phase != success || original.After || original.Undo {
		return ErrConflict
	}

	// Compensation always uses the provider's own committed business values.
	if original.Pages != nil || len(original.Children) != 0 {
		return ErrConflict
	}

	id := "undo/" + u.Step

	if old := s.Tasks[id]; old != nil {
		if old.Phase.terminal() {
			n.emit(s, old, now)
		}

		return nil
	}

	input, err := json.Marshal(struct {
		Input        json.RawMessage `json:"input"`
		Output       json.RawMessage `json:"output"`
		OriginalStep string          `json:"original_step"`
		Reason       string          `json:"reason"`
	}{original.Input, original.Output, u.Step, u.Reason})
	if err != nil {
		return err
	}

	t := newTask(id, u.Node, false)
	t.Undo = true
	t.Phase = ready
	t.Input = input
	t.NextAt = now
	s.Tasks[id] = t

	return nil
}

func (s *runState) acceptUndoResult(o outcome) {
	c := s.Control

	if c == nil || c.Decision != "recovering" || c.UndoIndex >= len(c.Undos) {
		return
	}

	expected := c.Undos[c.UndoIndex]

	if o.Step != "undo/"+expected.Step || o.Node != expected.Node || o.Revision <= c.UndoRevision {
		return
	}

	// The authority can receive progress after a later attention or
	// rejection. Revisions are scoped to this one compensation task.
	c.UndoRevision = o.Revision
	if o.Phase == success {
		c.UndoIndex++
		c.UndoRevision = 0
		c.UndoSent = false
		c.FinalStatus = ""
		c.Problem = ""
	} else if o.Phase == rejected || o.Phase == attention || (o.Problem != nil && o.Problem.Kind == NeedsAttention) {
		c.FinalStatus = RequiresAttention
		c.Problem = "compensation_requires_attention"
	} else {
		c.FinalStatus = ""
		c.Problem = ""
	}
}
