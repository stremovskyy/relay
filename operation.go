package relay

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

// An invocation carries resolved arguments for one operation. A batch is a
// single window of independent calls. Only the caller knows what follows.
type invocation struct {
	Step      string            `json:"step"`
	Operation OperationSpec     `json:"operation"`
	Input     json.RawMessage   `json:"input,omitempty"`
	Batch     []json.RawMessage `json:"batch,omitempty"`
	Offset    int               `json:"offset,omitempty"`
	Total     int               `json:"total,omitempty"`
}

func (n *Node) dispatch(s *runState, t *taskState, op OperationSpec, now int64) {
	call := invocation{Step: t.ID, Operation: op}
	if t.Phase == grouping {
		call.Total = len(t.Children)

		if t.Pages != nil {
			call.Offset = t.Pages.Progress.Done
			call.Total = t.Pages.Progress.Total
		}

		for _, id := range t.Children {
			call.Batch = append(call.Batch, s.Tasks[id].Input)
		}
	} else {
		call.Input = t.Input
	}
	n.enqueue(s, op.Service, "invoke", now, func(m *message) {
		t.Command = m.ID
		m.Invoke = &call
	})
}

func (n *Node) acceptInvocation(s *runState, m message, now int64) error {
	call := m.Invoke
	if call == nil {
		return ErrUnauthorized
	}

	op := call.Operation
	binding := n.bindings[op.Key()]

	if binding == nil || !binding.spec.matches(op) {
		return ErrUnsupported
	}

	suffix, ok := strings.CutPrefix(call.Step, op.Key()+"#")
	index, err := strconv.Atoi(suffix)

	if !ok || err != nil || index < 1 || index > maxPlanSteps || strconv.Itoa(index) != suffix ||
		op.AttemptTimeout < 0 || !n.cfg.retryPolicy(op.Retry).valid() {
		return ErrUnauthorized
	}

	t := s.Tasks[call.Step]
	if t == nil {
		if call.Offset != 0 || len(s.Tasks) >= maxPlanSteps*(eachWindow+1) {
			return ErrUnauthorized
		}

		t = newTask(call.Step, call.Step, false)
		t.Operation = &op
		s.Tasks[t.ID] = t
	} else if t.Pages == nil || len(t.Children) != 0 || t.Phase != grouping ||
		t.Pages.Progress.Done != call.Offset || t.Pages.Progress.Total != call.Total ||
		!t.Operation.matches(op) {
		return ErrConflict
	}

	t.Command = m.ID
	t.Revision++

	if len(call.Batch) == 0 {
		if len(call.Input) == 0 || call.Total != 0 || call.Offset != 0 {
			return ErrUnauthorized
		}

		t.Input = call.Input
		t.Phase = ready
		t.NextAt = now

		return nil
	}

	if len(call.Input) != 0 || call.Total > n.progressLimit() || call.Offset < 0 || call.Offset >= call.Total ||
		len(call.Batch) != min(eachWindow, call.Total-call.Offset) {
		return ErrUnauthorized
	}

	t.Phase = grouping
	t.Started = true

	if call.Total > eachWindow && t.Pages == nil {
		t.Pages = &eachPages{Progress: itemProgress{Total: call.Total}}
	}

	if call.Offset == 0 && (s.Part != 0 || n.splitWindow(op, len(call.Batch))) {
		t.SplitTotal = call.Total
		t.part = s.Part
		s.Parts = max(s.Parts, t.partCount(len(call.Batch)))
	}

	start, end := t.bounds(len(call.Batch))

	if start == end {
		return ErrUnauthorized
	}

	s.openItems(t, call.Offset+start, call.Batch[start:end], now)

	return nil
}

// A short coalescing interval lets fast read-only results supersede
// progress. A slow handler still has a durable, scheduled progress report.
const reportDelay = 25 * time.Millisecond

// Take only unsent progress for this command. A claimed delivery may be
// in flight and must retain its exact message ID and payload until ACK.
func (s *runState) pendingReport(command string) *outbound {
	for id, out := range s.Outbox {
		m := out.Message

		if out.Attempts == 0 && m.Kind == "report" && m.Reply == command && m.Outcome != nil {
			delete(s.Outbox, id)

			return out
		}
	}

	return nil
}

func (n *Node) report(s *runState, t *taskState, now int64) {
	kind := "report"
	due := now
	if t.Undo {
		kind = "undo-result"
	} else if t.Operation != nil && t.Operation.ReadOnly {
		s.pendingReport(t.Command)

		if t.Phase == executing {
			due += reportDelay.Milliseconds()
		}
	}
	n.enqueueReport(s, t, kind, taskOutcome(t), due)
}

func (n *Node) enqueueReport(s *runState, t *taskState, kind string, o outcome, due int64) {
	n.enqueue(s, s.Origin, kind, due, func(m *message) {
		m.Reply = s.Tasks[t.Node].Command
		m.Outcome = &o
	})
}

func (n *Node) reportWindow(s *runState, t *taskState, now int64, complete bool) {
	due := now
	o := taskOutcome(t)

	// checkResultSize reserves a quarter of the envelope for metadata.
	// With smaller limits keep the original per-transaction batches.
	if t.Operation.ReadOnly && n.cfg.MaxMessageBytes >= 256<<10 {
		if !complete && t.Problem == nil && !s.Stopping {
			delay := reportDelay

			if t.SplitTotal != 0 {
				// Each part reports independently. Give its siblings one
				// interval each, at most 8, without postponing older progress.
				delay *= time.Duration(len(t.Children))
			}

			due += delay.Milliseconds()
		}

		if prev := s.pendingReport(t.Command); prev != nil {
			due = min(due, prev.NextAt)

			for _, old := range prev.Message.Outcome.Children {
				if c := s.Tasks[old.Step]; c != nil && !c.reportPending {
					o.Children = append(o.Children, old)
				}
			}
		}
	}

	for _, id := range t.Children {
		child := s.Tasks[id]

		if !child.reportPending {
			continue
		}

		child.reportPending = false
		o.Children = append(o.Children, taskOutcome(child))

		// The outbox owns this result until ACK. Paged histories and
		// compensation still require the provider's original values.
		if t.Pages == nil && !t.Operation.Reversible && child.Phase == success {
			child.Output = nil
		}
	}

	n.enqueueReport(s, t, "report", o, due)
}

// Publish one consistent view per changed window and transaction. Keep
// completed pages for local inspection, signals and compensation by step ID.
func (n *Node) advanceOperations(s *runState, now int64) error {
	if s.Stopping {
		for _, t := range s.Tasks {
			n.skipStopped(s, t, now)
		}
	}

	for _, t := range s.Tasks {
		if !t.childrenChanged {
			continue
		}

		t.childrenChanged = false
		complete, failed := s.windowResult(t)
		n.reportWindow(s, t, now, complete)

		if !complete {
			continue
		}

		if t.Pages != nil {
			if err := n.sealItems(s, t); err != nil {
				return err
			}

			t.Pages.Failure = failed

			if t.Pages.Progress.Done+t.part*t.width() < t.Pages.Progress.Total {
				continue
			}
		}

		t.Phase = success

		if failed != nil {
			t.Phase = rejected
			t.Problem = failed
		}
	}

	return nil
}

func (n *Node) acceptReport(s *runState, m message, now int64) error {
	o := m.Outcome

	if o == nil || m.Reply == "" {
		return ErrUnauthorized
	}

	spec, ok := s.Manifest.node(o.Node)

	if !ok || spec.Operation.Service != m.Source {
		return ErrUnauthorized
	}

	root := s.Tasks[o.Node]

	if root.Command == "" {
		return ErrUnauthorized
	}

	if m.Reply != root.Command {
		// A delayed progress report from a sealed window still needs an ACK.
		if spec.Each && root.Pages != nil && root.Pages.Progress.Done > 0 {
			return nil
		}

		return ErrUnauthorized
	}

	switch m.Kind {
	case "undo-result":
		if !spec.Operation.Reversible || !validResult(*o) {
			return ErrUnauthorized
		}

		s.acceptUndoResult(*o)

		return nil

	case "report":
		if o.Step != root.ID {
			return ErrUnauthorized
		}

	default:
		return ErrUnauthorized
	}

	if root.Phase.terminal() {
		return nil
	}

	if !spec.Each {
		if err := n.applyReport(s, root, *o, now); err != nil {
			return err
		}

		if spec.Operation.ReadOnly && root.Revision > 0 {
			delete(s.Outbox, m.Reply)
		}

		return nil
	}

	if len(o.Children) > len(root.Children) || len(o.Children) == 0 {
		return ErrUnauthorized
	}

	for _, child := range o.Children {
		task := s.Tasks[child.Step]

		if task == nil || task.Parent != root.ID {
			return ErrUnauthorized
		}

		if err := n.applyReport(s, task, child, now); err != nil {
			return err
		}
	}

	// A single part cannot acknowledge its siblings. Until all have
	// reported, the original delivery can repair an interrupted admission.
	if s.Outbox[m.Reply] != nil {
		for _, id := range root.Children {
			if s.Tasks[id].Revision == 0 {
				return nil
			}
		}

		delete(s.Outbox, m.Reply)
	}

	return nil
}

func validResult(o outcome) bool {
	if len(o.Children) != 0 || o.Items != nil {
		return false
	}

	switch o.Phase {
	case success:
		return len(o.Output) > 0
	case ready, executing, retrying, attention, rejected, skipped:
		return len(o.Output) == 0
	default:
		return false
	}
}

func (n *Node) applyReport(s *runState, t *taskState, o outcome, now int64) error {
	if o.Step != t.ID || o.Node != t.Node || !validResult(o) || o.Attempt < 0 {
		return ErrUnauthorized
	}

	if t.Phase.terminal() || t.Revision >= o.Revision {
		return nil
	}

	t.Attempt = o.Attempt
	t.Started = o.Attempt > 0
	t.Revision = o.Revision
	if o.Phase.terminal() {
		n.finish(s, t, o.Phase, o.Output, o.Problem, now)
	} else {
		t.Phase = o.Phase
		t.Problem = o.Problem
		n.progress(s, t, now)
	}

	return nil
}
