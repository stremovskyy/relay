package relay

import (
	"context"
	"encoding/json"
)

// ExportDiagnostics produces a bounded JSON report for sharing with support.
// It includes only SDK-defined labels and aggregate counts. The caller owns
// authorization, review, storage and delivery.
func (r Run[O]) ExportDiagnostics(ctx context.Context) ([]byte, error) {
	if r.node == nil {
		return nil, ErrInvalidRun
	}

	return r.node.ExportDiagnostics(ctx, r.Tenant, r.ID)
}

// Keep this independent of Snapshot and Inspection. New runtime fields must
// never become part of a shared report implicitly.
type diagnosticReport struct {
	Format                int              `json:"format"`
	RelayVersion          string           `json:"relay_version"`
	State                 Status           `json:"state"`
	Code                  string           `json:"code,omitempty"`
	CancellationRequested bool             `json:"cancellation_requested,omitempty"`
	ItemsTotal            int              `json:"items_total"`
	ItemsCompleted        int              `json:"items_completed"`
	OutboxPending         int              `json:"outbox_pending"`
	InboxRecords          int              `json:"inbox_records"`
	Main                  diagnosticCounts `json:"main"`
	AfterSuccess          diagnosticCounts `json:"after_success"`
	Compensation          diagnosticCounts `json:"compensation"`
}
type diagnosticCounts struct {
	States   map[phase]int  `json:"states,omitempty"`
	Problems map[string]int `json:"problems,omitempty"`
	Retried  int            `json:"retried,omitempty"`
}

// ExportDiagnostics describes the run projection and this service's local
// work. Counts include collection parents and individual items.
func (n *Node) ExportDiagnostics(ctx context.Context, tenant, id string) ([]byte, error) {
	s, _, err := n.readRun(ctx, tenant, id)
	if err != nil {
		return nil, err
	}

	v := s.runStatus()

	report := diagnosticReport{
		Format: 1, RelayVersion: Version, State: v.State, Code: diagnosticCode(v.Code),
		CancellationRequested: v.CancellationRequested,
		ItemsTotal:            v.ItemsTotal, ItemsCompleted: v.ItemsCompleted,
		OutboxPending: len(s.Outbox), InboxRecords: len(s.Inbox),
	}

	for _, t := range s.Tasks {
		group := &report.Main
		if t.Undo {
			group = &report.Compensation
		} else if t.After {
			group = &report.AfterSuccess
		}
		code := ""

		if t.Problem != nil {
			code = t.Problem.Code
		}

		group.add(t.Phase, t.Attempt, code, 1)

		if t.Pages == nil {
			continue
		}

		// Live children are already in Tasks. Count the common first-attempt
		// successes in bulk and visit only exceptions from sealed windows.
		g := t.Pages.Progress
		group.add(success, 1, "", g.Done-len(g.Exceptions))

		for _, st := range g.Exceptions {
			group.add(phase(st.State), st.Attempt, st.Code, 1)
		}

		future := waiting

		if t.Phase.terminal() {
			future = skipped
		}

		group.add(future, 0, "", g.Total-g.Done-len(t.Children))
	}

	return json.Marshal(report)
}

func (g *diagnosticCounts) add(state phase, attempt int, code string, count int) {
	if count == 0 {
		return
	}

	if g.States == nil {
		g.States = make(map[phase]int)
	}

	g.States[state] += count

	if attempt > 1 {
		g.Retried += count
	}

	if code != "" {
		if g.Problems == nil {
			g.Problems = make(map[string]int)
		}

		g.Problems[diagnosticCode(code)] += count
	}
}

// Even syntactically valid failure codes can contain customer identifiers.
func diagnosticCode(code string) string {
	switch code {
	case "",
		"fanout_limit",
		"fanout_result_limit",
		"value_limit",
		signalExpired,
		signalPending,
		timerPending,
		recheckPending,
		"invalid_recheck",
		"worker_stopped",
		"deadline_exceeded",
		"timer_not_resumed",
		"retry_budget_exhausted",
		"invalid_input_binding",
		"invalid_fanout_input",
		"dependency_failed",
		"handler_version_missing",
		"handler_panic",
		"atomic_handler_panic",
		"partial_step_effects",
		"partial_effects_require_business_recovery",
		"missing_quiescence_proof",
		"unresolved_effects_before_rejection",
		"untracked_external_outcome":
		return code
	default:
		return "other"
	}
}
