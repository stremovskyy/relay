package relay

import (
	"encoding/json"
	"slices"
	"strconv"

	"github.com/stremovskyy/relay/internal/routing"
	"github.com/stremovskyy/relay/store"
)

// Status describes the main workflow outcome independently of AfterSuccess work.
type Status string

const (
	Accepted          Status = "ACCEPTED"
	Running           Status = "RUNNING"
	Reconciling       Status = "RECONCILING"
	Cancelling        Status = "CANCELLING"
	Compensating      Status = "COMPENSATING"
	Succeeded         Status = "SUCCEEDED"
	Failed            Status = "FAILED"
	Cancelled         Status = "CANCELLED"
	Compensated       Status = "COMPENSATED"
	RequiresAttention Status = "REQUIRES_ATTENTION"
)

// Terminal reports whether the main decision is final. RequiresAttention may be resumable.
func (s Status) Terminal() bool {
	return s == Succeeded || s == Failed || s == Cancelled || s == Compensated
}

type phase string

const (
	waiting   phase = "waiting"
	ready     phase = "ready"
	executing phase = "executing"
	retrying  phase = "retrying"
	attention phase = "attention"
	grouping  phase = "grouping"
	success   phase = "succeeded"
	rejected  phase = "rejected"
	skipped   phase = "skipped"
)

func (p phase) terminal() bool { return p == success || p == rejected || p == skipped }

// StepStatus summarizes one projected step.
type StepStatus struct {
	State        string `json:"state"`
	Attempt      int    `json:"attempt"`
	Code         string `json:"code,omitempty"`
	AfterSuccess bool   `json:"after_success,omitempty"`
}

// Snapshot contains the workflow projection. Its result and identifiers may be sensitive.
type Snapshot struct {
	ID                    string                `json:"id"`
	Tenant                string                `json:"tenant"`
	Workflow              string                `json:"workflow"`
	Version               string                `json:"version"`
	State                 Status                `json:"state"`
	Authority             string                `json:"authority"`
	Sequence              uint64                `json:"sequence"`
	UpdatedAt             int64                 `json:"updated_at"`
	Code                  string                `json:"code,omitempty"`
	CancellationRequested bool                  `json:"cancellation_requested,omitempty"`
	Steps                 map[string]StepStatus `json:"steps"`
	Result                json.RawMessage       `json:"result,omitempty"`
}

type effectState struct {
	InputHash string          `json:"input_hash"`
	Phase     string          `json:"phase"`
	Result    json.RawMessage `json:"result,omitempty"`
	Problem   *Failure        `json:"problem,omitempty"`
	BeganAt   int64           `json:"began_at"`
	Attempts  int             `json:"attempts"`
	Resolves  int             `json:"resolves"`
}
type signalState struct {
	Key        string          `json:"key"`
	Hash       string          `json:"hash"`
	Value      json.RawMessage `json:"value"`
	Late       bool            `json:"late,omitempty"`
	ReceivedAt int64           `json:"received_at,omitempty"`
}
type taskState struct {
	reportPending   bool         // provider child changed in this transaction
	childrenChanged bool         // transient, consumed by advance before commit
	parts           []*taskState // inspection only
	part            int          // derived from the record containing this collection
	SplitTotal      int          `json:"split_total,omitempty"`
	// Command correlates the active remote operation or item window with its reports.
	Command       string                  `json:"command,omitempty"`
	Operation     *OperationSpec          `json:"operation,omitempty"`
	ID            string                  `json:"id"`
	Node          string                  `json:"node"`
	Parent        string                  `json:"parent,omitempty"`
	Undo          bool                    `json:"undo,omitempty"`
	After         bool                    `json:"after,omitempty"`
	Phase         phase                   `json:"phase"`
	Input         json.RawMessage         `json:"input,omitempty"`
	Output        json.RawMessage         `json:"output,omitempty"`
	Problem       *Failure                `json:"problem,omitempty"`
	Started       bool                    `json:"started,omitempty"`
	Token         uint64                  `json:"token"`
	Attempt       int                     `json:"attempt"`
	RetryBase     int                     `json:"retry_base"`
	Revision      uint64                  `json:"revision"`
	LeaseUntil    int64                   `json:"lease_until,omitempty"`
	NextAt        int64                   `json:"next_at,omitempty"`
	Pages         *eachPages              `json:"pages,omitempty"`
	ResultBytes   int                     `json:"result_bytes,omitempty"`
	Children      []string                `json:"children,omitempty"`
	Effects       map[string]*effectState `json:"effects"`
	Signals       map[string]signalState  `json:"signals,omitempty"`
	WaitDeadlines map[string]int64        `json:"wait_deadlines,omitempty"`
	Timers        map[string]timerState   `json:"timers,omitempty"`
}
type outcome struct {
	Node     string          `json:"node"`
	Step     string          `json:"step"`
	Phase    phase           `json:"phase"`
	Revision uint64          `json:"revision"`
	Attempt  int             `json:"attempt"`
	Output   json.RawMessage `json:"output,omitempty"`
	Problem  *Failure        `json:"problem,omitempty"`
	Items    *itemProgress   `json:"items,omitempty"`
	Children []outcome       `json:"children,omitempty"`
	After    bool            `json:"after,omitempty"`
}
type undoCommand struct {
	Node   string `json:"node"`
	Step   string `json:"step"`
	Reason string `json:"reason"`
}
type controlState struct {
	Decision         string             `json:"decision,omitempty"`
	Reason           string             `json:"reason,omitempty"`
	Global           map[string]outcome `json:"global"`
	Undos            []undoCommand      `json:"undos,omitempty"`
	UndoIndex        int                `json:"undo_index"`
	UndoRevision     uint64             `json:"undo_revision,omitempty"`
	UndoSent         bool               `json:"undo_sent,omitempty"`
	FinalStatus      Status             `json:"final_status,omitempty"`
	Problem          string             `json:"problem,omitempty"`
	Revision         uint64             `json:"revision"`
	LastSnapshotHash string             `json:"last_snapshot_hash,omitempty"`
}
type outbound struct {
	Message  message `json:"message"`
	NextAt   int64   `json:"next_at"`
	Attempts int     `json:"attempts"`
}
type runState struct {
	refilled  bool // start a newly leased sibling before waiting on transport
	tx        store.Transaction
	InputPage uint64 `json:"input_page,omitempty"`

	Part            int                   `json:"part,omitempty"`
	Parts           int                   `json:"parts,omitempty"`
	Trace           map[string]string     `json:"trace,omitempty"`
	Schema          int                   `json:"schema"`
	ID              string                `json:"id"`
	Tenant          string                `json:"tenant"`
	Origin          string                `json:"origin"`
	Manifest        *Manifest             `json:"manifest,omitempty"`
	Input           json.RawMessage       `json:"input,omitempty"`
	InputHash       string                `json:"input_hash"`
	CreatedAt       int64                 `json:"created_at"`
	UpdatedAt       int64                 `json:"updated_at"`
	Tasks           map[string]*taskState `json:"tasks"`
	Outcomes        map[string]outcome    `json:"outcomes"`
	Inbox           map[string]string     `json:"inbox"`
	Outbox          map[string]*outbound  `json:"outbox"`
	MessageSequence uint64                `json:"message_sequence"`
	Stopping        bool                  `json:"stopping,omitempty"`
	StopReason      string                `json:"stop_reason,omitempty"`
	Control         *controlState         `json:"control,omitempty"`
	Snapshot        Snapshot              `json:"snapshot"`
}

func itemID(parent string, i int) string {
	// Keep six digits for ordinary indices and the full decimal value above them.
	var buf [20]byte
	digits := strconv.AppendInt(buf[:0], int64(i), 10)
	const zeros = "000000"

	return parent + "/item/" + zeros[:max(0, len(zeros)-len(digits))] + string(digits)
}

func (s *runState) stopping(t *taskState) bool {
	return s.Stopping && !t.After && !t.Undo
}

// Allocate optional state only on the first write.
func put[V any](entries *map[string]V, name string, value V) {
	if *entries == nil {
		*entries = make(map[string]V)
	}

	(*entries)[name] = value
}

func newTask(id, node string, after bool) *taskState {
	return &taskState{
		ID:      id,
		Node:    node,
		After:   after,
		Phase:   waiting,
		Effects: map[string]*effectState{},
	}
}

// Both roles keep an inbox and outbox. Only the submitting service stores a plan.
func newState(id, tenant, origin string, now int64) *runState {
	return &runState{
		Schema: 3, ID: id, Tenant: tenant, Origin: origin, CreatedAt: now,
		Tasks:    map[string]*taskState{},
		Outcomes: map[string]outcome{},
		Inbox:    map[string]string{},
		Outbox:   map[string]*outbound{},
		Snapshot: Snapshot{ID: id, Tenant: tenant, Authority: origin, State: Accepted},
	}
}

func (s *runState) operation(id string) (OperationSpec, bool) {
	if s.Manifest != nil {
		spec, ok := s.Manifest.node(id)

		return spec.Operation, ok
	}

	root := s.Tasks[id]

	if root == nil || root.Operation == nil {
		return OperationSpec{}, false
	}

	return *root.Operation, true
}

// The caller mirrors remote progress but must never claim the provider's work.
func (s *runState) delegated(t *taskState) bool {
	return s.Control != nil && s.Tasks[t.Node].Command != ""
}

func (s *runState) wake() int64 {
	next := store.Idle

	for _, o := range s.Outbox {
		if o.NextAt < next {
			next = o.NextAt
		}
	}

	for _, t := range s.Tasks {
		if s.delegated(t) {
			continue
		}

		due := store.Idle

		switch t.Phase {
		case ready, retrying:
			due = t.NextAt
		case executing:
			due = t.LeaseUntil
		}

		if due < next {
			next = due
		}
	}

	return next
}

func sortedTasks(s *runState) []string {
	ids := make([]string, 0, len(s.Tasks))

	for id := range s.Tasks {
		ids = append(ids, id)
	}

	slices.Sort(ids)

	return ids
}

func taskOutcome(t *taskState) outcome {
	return outcome{
		Node:     t.Node,
		Step:     t.ID,
		Phase:    t.Phase,
		Revision: t.Revision,
		Attempt:  t.Attempt,
		Output:   t.Output,
		Problem:  t.Problem,
		After:    t.After,
	}
}

// The caller already holds the operation inputs and outputs in the task or its
// history pages. Only the workflow result belongs in the public projection.
func controlOutcome(s *runState, t *taskState) outcome {
	o := taskOutcome(t)

	if t.ID != s.Manifest.Result {
		o.Output = nil
	}

	if t.Pages != nil {
		o.Items = &t.Pages.Progress
	}

	if len(t.Children) == 0 {
		return o
	}

	old := s.Control.Global[t.ID]

	if old.Revision < t.Revision && !old.Phase.terminal() {
		o.Children = old.Children[:0]
	}

	if cap(o.Children) < len(t.Children) {
		o.Children = make([]outcome, 0, len(t.Children))
	}

	for _, id := range t.Children {
		if c := s.Tasks[id]; c != nil {
			child := taskOutcome(c)
			child.Output = nil
			o.Children = append(o.Children, child)
		}
	}

	return o
}

// decodeState rejects structural corruption before any callback or transition
// runs. Validate backups separately.
func (n *Node) decodeState(row store.Record) (*runState, error) {
	var s *runState

	head, data, err := splitStatus(row.Data)
	if err != nil {
		return nil, err
	}

	if head != nil && len(data) == 1 && data[0] == prunedState {
		return nil, ErrPruned
	}

	if err := unmarshalState(data, n.cfg.MaxStateBytes, &s); err != nil {
		return nil, err
	}

	bad := func() (*runState, error) { return nil, ErrCorruptState }

	if s == nil || s.Schema != 3 || s.Part < 0 || s.Part >= maxParts || s.Parts < 0 || s.Parts > maxParts ||
		partID(s.ID, s.Part) != row.Key.Run || s.Tenant != row.Key.Tenant ||
		!s.Snapshot.State.valid() || s.Tasks == nil || s.Outcomes == nil || s.Inbox == nil || s.Outbox == nil ||
		!routing.ValidIdentifier(s.Origin) || s.InputPage > row.PageCount {
		return bad()
	}

	caller := s.Origin == row.Key.Service

	if (s.Part != 0 || s.Parts != 0) && caller {
		return bad()
	}

	if caller != (s.Control != nil) || caller != (s.Manifest != nil) {
		return bad()
	}

	if c := s.Control; c != nil {
		if !digestPattern.MatchString(s.Manifest.Hash) || c.Global == nil ||
			c.UndoIndex < 0 || c.UndoIndex > len(c.Undos) || (c.Decision == "recovering" && c.UndoIndex == len(c.Undos)) {
			return bad()
		}

		for _, spec := range s.Manifest.Nodes {
			root := s.Tasks[spec.ID]

			if root == nil || root.Node != spec.ID || root.Parent != "" || root.Undo || root.Operation != nil ||
				root.After != spec.After {
				return bad()
			}

			if spec.Operation.Service == row.Key.Service && root.Command != "" {
				return bad()
			}

			if !spec.Each && (root.Pages != nil || len(root.Children) > 0 || root.Phase == grouping) {
				return bad()
			}
		}
	}

	var children, links int

	for id, t := range s.Tasks {
		if t == nil || t.ID != id || t.Effects == nil ||
			t.RetryBase < 0 || t.RetryBase > t.Attempt || len(t.Timers)+len(t.WaitDeadlines) > maxWaits {
			return bad()
		}

		root := s.Tasks[t.Node]

		if root == nil || root.Parent != "" || root.Undo || root.Node != t.Node || root.After != t.After {
			return bad()
		}

		if caller {
			if _, ok := s.Manifest.node(t.Node); !ok {
				return bad()
			}
		} else if root.Operation == nil || root.Operation.Service != row.Key.Service || root.Command == "" {
			return bad()
		}

		if (t.Pages != nil || len(t.Children) != 0 || t.Phase == grouping) && (t.Undo || t.Parent != "") {
			return bad()
		}

		if t.Parent != "" {
			if t.Undo || t.Parent != t.Node {
				return bad()
			}

			children++
		} else if !t.Undo && t.ID != t.Node {
			return bad()
		}

		switch t.Phase {
		case waiting, ready, executing, retrying, attention, grouping, success, rejected, skipped:
		default:
			return bad()
		}

		for _, e := range t.Effects {
			if e == nil {
				return bad()
			}
		}

		if t.SplitTotal != 0 {
			t.part = s.Part

			if !t.validPartition(s.Parts, n.progressLimit()) || caller {
				return bad()
			}
		} else if s.Part != 0 && t.Parent == "" {
			return bad()
		}
		offset := t.part * t.width()

		if t.Pages != nil {
			if !t.validPages(row.PageCount, n.progressLimit()) {
				return bad()
			}

			offset += t.Pages.Progress.Done
		}

		paged := t.Pages != nil && t.Pages.OutputInPages

		if paged && (!caller || t.Phase != success || !s.usePageOutput(t)) {
			return bad()
		}

		if caller && t.Phase == success && (id == s.Manifest.Result || t.Pages != nil || len(t.Children) > 0) {
			o, ok := s.Outcomes[id]

			if !ok || (len(t.Output) == 0) != paged || o.Phase != success {
				return bad()
			}

			o.Output = t.Output
			s.Outcomes[id] = o
		}

		for i, child := range t.Children {
			if child != itemID(t.ID, offset+i) || s.Tasks[child] == nil || s.Tasks[child].Parent != t.ID {
				return bad()
			}

			links++
		}
	}

	if children != links {
		return bad()
	}

	for _, out := range s.Outbox {
		if out == nil {
			return bad()
		}
	}

	// Rebuild projections after validating every child link. Reversible
	// tasks retain the individual inputs and outputs needed for recovery.
	if c := s.Control; c != nil {
		for id, o := range c.Global {
			if o.Items != nil && !o.Items.valid(n.progressLimit()) {
				return bad()
			}

			if t := s.Tasks[id]; t != nil && (id == s.Manifest.Result || len(t.Children) > 0 || t.Pages != nil) {
				local := controlOutcome(s, t)
				o.Children, o.Items = local.Children, local.Items

				if id == s.Manifest.Result && t.Phase == success {
					o.Output = t.Output

					if s.Snapshot.State == Succeeded {
						s.Snapshot.Result = t.Output
					}
				}

				c.Global[id] = o
			}
		}
	}

	return s, nil
}
