package relay

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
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
	if t.Parent != "" || t.Undo {
		n.progress(s, t, now)

		return
	}

	o := taskOutcome(s, t)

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
			s.acceptUndoResult(o)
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

// advance applies local transitions until the next action needs a worker or a peer.
func (n *Node) advance(s *runState, now int64) error {
	const maxPasses = 1024

	for pass := 0; pass < maxPasses; pass++ {
		changed := n.stopOnFailure(s, now)

		for _, id := range sortedTasks(s) {
			// A preceding parent may have sealed this child during the pass.
			t := s.Tasks[id]

			if t == nil || t.Undo {
				continue
			}

			moved, err := n.advanceTask(s, t, now)
			if err != nil {
				return err
			}

			changed = changed || moved
		}

		recoveryChanged, err := n.advanceRecovery(s, now)
		if err != nil {
			return err
		}

		if !changed && !recoveryChanged {
			if s.Control != nil {
				n.project(s, now)
			}

			return nil
		}
	}

	return errors.New("relay: transition budget exceeded")
}

func (n *Node) advanceTask(s *runState, t *taskState, now int64) (bool, error) {
	sleeping := len(t.Timers) != 0 && len(t.WaitDeadlines) == 0 && waitingForEvent(t)
	retryBeforeIntent := t.Phase == retrying && t.Problem != nil && len(t.Effects) == 0 &&
		(t.Problem.Kind == Retryable || sleeping)

	if s.stopping(t) && !t.Phase.terminal() && (!t.Started || retryBeforeIntent) {
		n.finish(s, t, skipped, nil, &Failure{Kind: Rejected, Code: "cancelled_before_start"}, now)

		return true, nil
	}

	if t.Parent != "" {
		return false, nil
	}

	spec, ok := s.Manifest.node(t.Node)

	if !ok {
		return false, errors.New("relay: persisted task has no plan node")
	}

	if t.Phase == grouping {
		return n.advanceEach(s, t, now)
	}

	if t.Phase != waiting {
		return false, nil
	}

	// Local after-success tasks require the decision, even when the final
	// handler has returned successfully during cancellation.
	if t.After && s.Control != nil && s.Control.Decision != "succeeded" {
		return false, nil
	}

	failed := false

	for _, dep := range spec.Dependencies {
		o, ok := s.Outcomes[dep]

		if !ok || !o.Phase.terminal() {
			return false, nil
		}

		if o.Phase != success {
			failed = true
		}
	}

	if failed {
		n.finish(s, t, skipped, nil, &Failure{Kind: Rejected, Code: "dependency_failed"}, now)

		return true, nil
	}

	if s.InputPage != 0 && usesInput(spec.Input) && len(s.Input) == 0 {
		raw, err := s.tx.ReadPage(s.InputPage)
		if err != nil {
			return false, err
		}

		if digest(raw) != s.InputHash {
			return false, ErrCorruptState
		}

		s.Input = raw
	}

	input, err := resolveExpr(s, spec.Input)

	if errors.Is(err, errNotReady) {
		return false, nil
	}

	if err != nil {
		n.parkTask(s, t, "invalid_input_binding", now)

		return true, nil
	}

	t.Input = input

	if spec.Each {
		return true, n.openEach(s, t, spec.Input, now)
	}

	t.Phase = ready
	t.NextAt = now
	t.Revision++

	return true, nil
}

func (n *Node) parkTask(s *runState, t *taskState, code string, now int64) {
	t.Phase = attention
	t.LeaseUntil = 0
	t.Problem = &Failure{Kind: NeedsAttention, Code: code}
	t.Revision++
	n.progress(s, t, now)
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
