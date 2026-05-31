package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/stremovskyy/relay/store"
)

var errNotReady = errors.New("relay: dependency not ready")

func resolveExpr(s *runState, e Expr) (json.RawMessage, error) {
	var raw json.RawMessage

	switch {
	case e.Node == "$input":
		if len(s.Input) == 0 {
			return nil, errNotReady
		}

		raw = s.Input

	case e.Node != "":
		o, ok := s.Outcomes[e.Node]

		if !ok || o.Phase != success {
			return nil, errNotReady
		}

		raw = o.Output

	case e.Fields != nil:
		fields := map[string]json.RawMessage{}

		for k, v := range e.Fields {
			b, err := resolveExpr(s, v)
			if err != nil {
				return nil, err
			}

			fields[k] = b
		}

		b, err := json.Marshal(fields)
		if err != nil {
			return nil, err
		}

		raw = b

	case e.Constant != nil:
		raw = e.Constant
	default:
		return nil, errors.New("relay: invalid input expression")
	}

	for _, part := range e.Path {
		var object map[string]json.RawMessage

		if err := json.Unmarshal(raw, &object); err != nil {
			return nil, err
		}

		var ok bool
		raw, ok = object[part]

		if !ok {
			return nil, fmt.Errorf("relay: missing JSON field %s", part)
		}
	}

	return append(json.RawMessage(nil), raw...), nil
}

func (n *Node) emit(s *runState, t *taskState, now int64) {
	if t.Parent != "" {
		n.progress(s, t, now)

		return
	}

	o := taskOutcome(s, t)

	if t.Undo {
		if s.Control != nil {
			_ = n.acceptUndoResult(s, o, now)
		} else {
			n.enqueue(s, s.Manifest.authority(), "undo-result", now, func(m *message) { m.Outcome = &o })
		}

		return
	}

	if t.Phase.terminal() {
		setOutcome(s.Outcomes, o)
		targets := map[string]bool{}

		for _, child := range s.Manifest.Nodes {
			if child.After && t.Node == s.Manifest.Result && s.Control != nil && s.Control.Decision != "succeeded" {
				continue
			}

			if contains(child.Dependencies, t.Node) && child.Operation.Service != n.cfg.Service {
				targets[child.Operation.Service] = true
			}
		}

		names := make([]string, 0, len(targets))

		for target := range targets {
			names = append(names, target)
		}

		sort.Strings(names)

		for _, target := range names {
			n.enqueue(s, target, "dependency", now, func(m *message) { m.Outcome = &o })
		}
	}

	n.progress(s, t, now)
}

func (n *Node) progress(s *runState, t *taskState, now int64) {
	if t.Parent != "" {
		// Report the whole collection once per transaction, after all child
		// transitions have been applied. No intermediate state was committed.
		parent := s.Tasks[t.Parent]
		parent.Revision++
		parent.childrenChanged = true

		return
	}

	o := controlOutcome(s, t)

	if t.Undo {
		if s.Control != nil {
			_ = n.acceptUndoResult(s, o, now)
		} else {
			n.enqueue(s, s.Manifest.authority(), "undo-result", now, func(m *message) { m.Outcome = &o })
		}

		return
	}

	if s.Control != nil {
		setOutcome(s.Control.Global, o)
	} else {
		n.enqueue(s, s.Manifest.authority(), "report", now, func(m *message) { m.Outcome = &o })
	}
}

func (n *Node) finish(s *runState, t *taskState, p phase, out json.RawMessage, problem *Failure, now int64) {
	if t.Phase.terminal() {
		return
	}

	if t.Parent != "" {
		s.Tasks[t.Parent].ResultBytes += len(out)
	}

	t.Phase = p
	t.Output = out
	t.Problem = problem
	t.LeaseUntil = 0
	t.NextAt = 0
	t.Revision++

	if t.ID == s.Manifest.Result && s.Control != nil && p == success && s.Control.Decision != "stopping" {
		s.Control.Decision = "succeeded"
		s.Control.FinalStatus = Succeeded
		s.Control.Problem = ""
	}

	// Decide before publishing the terminal result. A cancelled final Each
	// can have successful children which must be compensated, not announced.
	n.emit(s, t, now)
}

func (n *Node) advance(s *runState, now int64) error {
	// Every iteration either finalizes or readies a finite task. No graph I/O
	// and no application handler executes inside this state transition.
	for pass := 0; pass < 1024; pass++ {
		changed := false

		if s.Control != nil {
			c := s.Control

			if c.Decision == "" || c.Decision == "committing" {
				for _, o := range c.Global {
					if !o.After && (o.Phase == rejected || o.Phase == skipped) {
						n.stop(s, "failed", now)
						changed = true
						break
					}
				}
			}
		}

		for _, id := range sortedTasks(s) {
			t := s.Tasks[id]

			// A preceding parent may have sealed this child during the pass.
			if t == nil || t.Undo {
				continue
			}

			retryBeforeIntent := t.Phase == retrying && t.Problem != nil && t.Problem.Kind == Retryable &&
				len(t.Effects) == 0

			if s.stopping(t) && !t.Phase.terminal() && (!t.Started || retryBeforeIntent) {
				n.finish(s, t, skipped, nil, &Failure{Kind: Rejected, Code: "cancelled_before_start"}, now)
				changed = true
				continue
			}

			if t.Parent != "" {
				continue
			}

			spec, ok := s.Manifest.node(t.Node)

			if !ok {
				return errors.New("relay: persisted task has no plan node")
			}

			if t.Phase == grouping {
				moved, err := n.advanceEach(s, t, now)
				if err != nil {
					return err
				}

				changed = changed || moved
				continue
			}

			if t.Phase != waiting {
				continue
			}

			// Local after-success tasks require the decision, not just the
			// final task's physical success while cancellation is in progress.
			if t.After && s.Control != nil && s.Control.Decision != "succeeded" {
				continue
			}

			complete := true
			allOK := true

			for _, dep := range spec.Dependencies {
				o, ok := s.Outcomes[dep]

				if !ok || !o.Phase.terminal() {
					complete = false
					break
				}

				if o.Phase != success {
					allOK = false
				}
			}

			if !complete {
				continue
			}

			if !allOK {
				n.finish(s, t, skipped, nil, &Failure{Kind: Rejected, Code: "dependency_failed"}, now)
				changed = true
				continue
			}

			if s.InputPage != 0 && usesInput(spec.Input) && len(s.Input) == 0 {
				raw, err := s.tx.ReadPage(s.InputPage)
				if err != nil {
					return err
				}

				if digest(raw) != s.InputHash {
					return ErrCorruptState
				}

				s.Input = raw
			}

			input, err := resolveExpr(s, spec.Input)

			if errors.Is(err, errNotReady) {
				continue
			}

			if err != nil {
				t.Phase = attention
				t.Problem = &Failure{Kind: NeedsAttention, Code: "invalid_input_binding"}
				t.Revision++
				n.progress(s, t, now)
				changed = true
				continue
			}

			t.Input = input
			if spec.Each {
				// Estimate space for flat arrays. Nested commas can overestimate
				// the count, so bound the hint by both payload size and policy.
				hint := min(bytes.Count(input, []byte(","))+1, len(input)/4+1, n.cfg.MaxFanout)
				items := make([]json.RawMessage, 0, hint)

				if err := json.Unmarshal(input, &items); err != nil {
					n.finish(s, t, rejected, nil, &Failure{Kind: Rejected, Code: "invalid_fanout_input"}, now)
					changed = true
					continue
				}

				if len(items) > n.cfg.MaxFanout {
					t.Phase = attention
					t.Problem = &Failure{Kind: NeedsAttention, Code: "fanout_limit"}
					t.Revision++
					n.progress(s, t, now)
					changed = true
					continue
				}

				t.Started = true
				t.Phase = grouping
				t.Revision++

				if err := n.startEach(s, t, items, now); err != nil {
					return err
				}

				if t.Pages != nil && len(spec.Input.Path) == 0 {
					s.releaseEachInput(spec.Input.Node)
				}

				n.progress(s, t, now)
			} else {
				t.Phase = ready
				t.NextAt = now
				t.Revision++
			}
			changed = true
		}

		if s.Stopping && !s.QuiescedSent {
			all := true
			local := []outcome{}

			for _, spec := range s.Manifest.Nodes {
				if spec.After || spec.Operation.Service != n.cfg.Service {
					continue
				}

				t := s.Tasks[spec.ID]

				if t == nil || !t.Phase.terminal() {
					all = false
					break
				}

				local = append(local, controlOutcome(s, t))
			}

			if all {
				s.QuiescedSent = true
				if s.Control != nil {
					s.Control.Quiesced[n.cfg.Service] = true

					for _, o := range local {
						setOutcome(s.Control.Global, o)
					}
				} else {
					n.enqueue(s, s.Manifest.authority(), "quiesced", now, func(m *message) { m.Outcomes = local })
				}
				changed = true
			}
		}

		if s.Control != nil && s.Control.Decision == "stopping" {
			all := true

			for _, service := range s.Manifest.services(true) {
				if !s.Control.Quiesced[service] {
					all = false
					break
				}
			}

			if all {
				n.prepareRecovery(s)
				changed = true
			}
		}

		if c := s.Control; c != nil && c.Decision == "recovering" && !c.UndoSent {
			if err := n.scheduleUndo(s, now); err != nil {
				return err
			}

			changed = true
		}

		if !changed {
			break
		}

		if pass == 1023 {
			return errors.New("relay: transition budget exceeded")
		}
	}

	if s.Control != nil {
		n.project(s, now)
	}

	return nil
}

func (s *runState) projection(expand bool) Snapshot {
	c := s.Control
	steps := len(s.Manifest.Nodes)

	for _, o := range c.Global {
		if expand && o.Items != nil {
			steps += o.Items.Total
		} else {
			steps += len(o.Children)
		}
	}

	view := Snapshot{
		ID:        s.ID,
		Tenant:    s.Tenant,
		Workflow:  s.Manifest.Name,
		Version:   s.Manifest.Version,
		Authority: s.Manifest.authority(),
		State:     Running,
		Steps:     make(map[string]StepStatus, steps),
	}

	for _, spec := range s.Manifest.Nodes {
		ss := StepStatus{State: string(waiting), AfterSuccess: spec.After}

		if o, ok := c.Global[spec.ID]; ok {
			ss.State = string(o.Phase)

			for _, child := range o.Children {
				cs := StepStatus{State: string(child.Phase), Attempt: child.Attempt, AfterSuccess: spec.After}

				if child.Problem != nil {
					cs.Code = child.Problem.Code
				}

				view.Steps[child.Step] = cs
			}

			ss.Attempt = o.Attempt

			if o.Problem != nil {
				ss.Code = o.Problem.Code
			}

			if !spec.After && !o.Phase.terminal() {
				if o.Phase == attention || (o.Problem != nil && o.Problem.Kind == NeedsAttention) {
					view.State = RequiresAttention

					if o.Problem != nil && view.Code == "" {
						view.Code = o.Problem.Code
					}
				} else if o.Problem != nil && (o.Problem.Kind == Uncertain || o.Problem.Kind == Pending) && view.State != RequiresAttention {
					view.State = Reconciling
				}
			}
		}

		view.Steps[spec.ID] = ss
	}

	if c.Decision == "stopping" {
		view.CancellationRequested = c.Reason == "cancelled"

		if view.State == Running {
			view.State = Cancelling
		}
	}

	if c.Decision == "recovering" {
		view.State = Compensating
	}

	if c.FinalStatus != "" {
		view.State = c.FinalStatus
	}

	if c.Problem != "" {
		view.Code = c.Problem
	}

	if view.State == Succeeded {
		view.Result = c.Global[s.Manifest.Result].Output
	}

	return view
}

// The authority can reconstruct the step view from its local and remote
// outcomes. Other services keep the last view received from the authority.
func (s *runState) snapshot() Snapshot {
	view := s.Snapshot

	if s.Control != nil {
		view.Steps = s.projection(true).Steps
	}

	if view.Steps == nil {
		view.Steps = map[string]StepStatus{}
	}

	for _, spec := range s.Manifest.Nodes {
		g, ok := s.Groups[spec.ID]

		if s.Control != nil {
			p := s.Control.Global[spec.ID].Items
			if p == nil {
				continue
			}

			g, ok = *p, true
		}

		if !ok {
			continue
		}

		terminal := phase(view.Steps[spec.ID].State).terminal()

		for i := 0; i < g.Total; i++ {
			id := itemID(spec.ID, i)

			if _, found := view.Steps[id]; found {
				continue
			}

			view.Steps[id] = g.status(i, spec.After, terminal)
		}
	}

	return view
}

func (n *Node) project(s *runState, now int64) {
	c := s.Control
	view := s.projection(false)
	raw, _ := json.Marshal(view)
	hash := digest(raw)

	if hash == c.LastSnapshotHash {
		return
	}

	c.LastSnapshotHash = hash
	c.Revision++
	view.Sequence = c.Revision
	view.UpdatedAt = now
	s.Snapshot = view

	if s.Origin != n.cfg.Service {
		n.enqueue(s, s.Origin, "status", now, func(m *message) {
			copy := view
			m.Status = &copy

			for id, o := range c.Global {
				if o.Items == nil {
					continue
				}

				if m.Groups == nil {
					m.Groups = map[string]itemProgress{}
				}

				m.Groups[id] = *o.Items
			}
		})
	}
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

	for _, service := range s.Manifest.services(true) {
		if service != n.cfg.Service {
			n.enqueue(s, service, "stop", now, func(m *message) { m.Reason = reason })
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
			undoCommand{Node: o.Node, Step: o.Step, Input: o.Input, Output: o.Output, Reason: c.Reason},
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

	n.enqueue(s, spec.Operation.Service, "undo", now, func(m *message) { m.Undo = &u })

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

	// For sealed pages only the owner holds the immutable business values.
	if original.Parent != "" && s.Tasks[original.Parent].Pages != nil && len(u.Input) == 0 && len(u.Output) == 0 {
		u.Input, u.Output = original.Input, original.Output
	}

	if !bytes.Equal(original.Input, u.Input) || !bytes.Equal(original.Output, u.Output) {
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
	}{u.Input, u.Output, u.Step, u.Reason})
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

func (n *Node) acceptUndoResult(s *runState, o outcome, now int64) error {
	c := s.Control

	if c == nil || c.Decision != "recovering" || c.UndoIndex >= len(c.Undos) {
		return nil
	}

	expected := c.Undos[c.UndoIndex]

	if o.Step != "undo/"+expected.Step || o.Node != expected.Node || o.Revision <= c.UndoRevision {
		return nil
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
	} else if strings.HasPrefix(o.Step, "undo/") {
		c.FinalStatus = ""
		c.Problem = ""
	}

	return nil
}
