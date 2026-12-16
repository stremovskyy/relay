package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/stremovskyy/relay/store"
)

// A window holds four waves at the default concurrency. Larger input blocks
// amortize reads and inserts while keeping the live task set small.
const (
	eachWindow = 32
	inputBlock = 256
)

type itemBlock struct {
	Parent string
	Offset int
	Items  []json.RawMessage
}

type eachPages struct {
	OutputInPages bool                              `json:"output_in_pages,omitempty"`
	Progress      itemProgress                      `json:"progress"`
	First         uint64                            `json:"first"`
	History       []pageRun                         `json:"history,omitempty"`
	Failure       *Failure                          `json:"failure,omitempty"`
	Signals       map[string]map[string]signalState `json:"signals,omitempty"`
}

// Pages normally occupy a single contiguous range. Record a new range
// only when another collection in the same run interleaves its writes.
type pageRun struct {
	Index int
	First uint64
}

func (p *eachPages) pageCount() int { return (p.Progress.Done + eachWindow - 1) / eachWindow }

func (p *eachPages) pageID(index int) uint64 {
	i := sort.Search(len(p.History), func(i int) bool { return p.History[i].Index > index })
	r := p.History[i-1]

	return r.First + uint64(index-r.Index)
}

// Completed first-attempt successes need no individual progress messages.
// Keep exceptions so public snapshots still expose every attempt and failure.
type itemProgress struct {
	Total      int                `json:"total"`
	Done       int                `json:"done"`
	Exceptions map[int]StepStatus `json:"exceptions,omitempty"`
}

func (p itemProgress) status(i int, after, terminal bool) StepStatus {
	if st, ok := p.Exceptions[i]; ok {
		return st
	}

	if i < p.Done {
		return StepStatus{State: string(success), Attempt: 1, AfterSuccess: after}
	}

	if terminal {
		return StepStatus{State: string(skipped), Code: "cancelled_before_start", AfterSuccess: after}
	}

	return StepStatus{State: string(waiting), AfterSuccess: after}
}

// MaxFanout governs admission on the owner. A client or another service
// may have a smaller admission limit and must still read accepted runs.
// An array in one message uses at least two bytes per item.
func (n *Node) progressLimit() int {
	return max(n.cfg.MaxFanout, n.cfg.MaxMessageBytes/2)
}

func (p itemProgress) valid(limit int) bool {
	if p.Total <= eachWindow || p.Total > limit || p.Done < 0 || p.Done > p.Total {
		return false
	}

	for i, st := range p.Exceptions {
		if i < 0 || i >= p.Done || !phase(st.State).terminal() {
			return false
		}
	}

	return true
}

func (t *taskState) validPages(count uint64, limit int) bool {
	p := t.Pages
	g := p.Progress

	if !g.valid(limit) || (len(p.History) == 0) != (g.Done == 0) {
		return false
	}

	var last uint64
	if t.Operation == nil {
		if p.First == 0 || p.First > count || uint64((g.Total-1)/inputBlock) > count-p.First {
			return false
		}

		last = p.First + uint64((g.Total-1)/inputBlock)
	} else if p.First != 0 {
		return false
	}

	for i, r := range p.History {
		if (i == 0 && r.Index != 0) || r.Index < 0 || r.Index >= p.pageCount() || r.First <= last || r.First > count {
			return false
		}

		next := p.pageCount()

		if i+1 < len(p.History) {
			next = p.History[i+1].Index
		}

		if next <= r.Index || next > p.pageCount() || uint64(next-r.Index-1) > count-r.First {
			return false
		}

		last = r.First + uint64(next-r.Index-1)
	}

	if t.Phase == grouping || t.assemblyPaused() {
		start, end := t.bounds(min(eachWindow, g.Total-g.Done))

		return g.Done%eachWindow == 0 && g.Done < g.Total &&
			(len(t.Children) == end-start || (t.Operation != nil && len(t.Children) == 0))
	}

	return t.Phase.terminal() && len(t.Children) == 0 && (t.Phase != success || g.Done+t.part*t.width() >= g.Total)
}

func (n *Node) openEach(s *runState, t *taskState, source Expr, now int64) error {
	// Commas in nested values can overestimate the number of items.
	hint := min(bytes.Count(t.Input, []byte(","))+1, len(t.Input)/4+1, n.cfg.MaxFanout)
	items := make([]json.RawMessage, 0, hint)

	if err := json.Unmarshal(t.Input, &items); err != nil {
		n.finish(s, t, rejected, nil, &Failure{Kind: Rejected, Code: "invalid_fanout_input"}, now)

		return nil
	}

	if len(items) > n.cfg.MaxFanout {
		n.parkTask(s, t, "fanout_limit", now)

		return nil
	}

	t.Started = true
	t.Phase = grouping
	t.Revision++

	if err := n.startEach(s, t, items, now); err != nil {
		return err
	}

	if t.Pages != nil && len(source.Path) == 0 {
		s.releaseEachInput(source.Node)
	}

	n.progress(s, t, now)

	return nil
}

func (n *Node) startEach(s *runState, t *taskState, items []json.RawMessage, now int64) error {
	if len(items) > eachWindow {
		t.Pages = &eachPages{Progress: itemProgress{Total: len(items)}}

		// Keep the original run input available for other bindings without
		// copying it through every claim, heartbeat and result transaction.
		if len(s.Input) > 0 && s.InputPage == 0 {
			s.InputPage = s.tx.AppendPage(s.Input)
		}

		for i := 0; i < len(items); i += inputBlock {
			page := itemBlock{Parent: t.ID, Offset: i, Items: items[i:min(i+inputBlock, len(items))]}
			data, err := marshalState(page, n.cfg.MaxStateBytes, "relay: input page exceeds state limit")
			if err != nil {
				return err
			}

			id := s.tx.AppendPage(data)

			if i == 0 {
				t.Pages.First = id
			}
		}

		t.Input = nil
		items = items[:eachWindow]
	}

	s.openItems(t, 0, items, now)

	return nil
}

// A direct dependency's array now lives in immutable input blocks. Keep
// its binding until all other local consumers have taken their inputs,
// including parked steps that can return to waiting on Resume.
func (s *runState) releaseEachInput(id string) {
	o, ok := s.Outcomes[id]

	if !ok || len(o.Output) == 0 {
		return
	}

	for _, spec := range s.Manifest.Nodes {
		t := s.Tasks[spec.ID]

		if t != nil && !t.Started && !t.Phase.terminal() && slices.Contains(spec.Dependencies, id) {
			return
		}
	}

	o.Output = nil
	s.Outcomes[id] = o
}

func (s *runState) openItems(t *taskState, offset int, items []json.RawMessage, now int64) {
	t.Children = make([]string, 0, len(items))

	for i, item := range items {
		id := itemID(t.ID, offset+i)
		child := newTask(id, t.Node, t.After)
		child.Parent = t.ID
		child.Phase = ready
		child.Input = item
		child.NextAt = now

		if t.Pages != nil && t.Pages.Signals[id] != nil {
			child.Signals = t.Pages.Signals[id]
			delete(t.Pages.Signals, id)
		}

		s.Tasks[id] = child
		t.Children = append(t.Children, id)
	}
}

func (n *Node) readPage(read func(uint64) ([]byte, error), id uint64, dest any) error {
	data, err := read(id)

	if errors.Is(err, store.ErrNotFound) {
		return ErrCorruptState
	}

	if err != nil {
		return err
	}

	if err := unmarshalState(data, n.cfg.MaxStateBytes, dest); err != nil {
		return ErrCorruptState
	}

	return nil
}

// One input block feeds several windows. Reuse storage for values skipped
// on this pass, transferring the active window's bytes to its tasks.
var inputBuffers = make(chan *[inputBlock]json.RawMessage, 4)

func (n *Node) nextItems(s *runState, t *taskState, now int64) error {
	p := t.Pages
	offset := p.Progress.Done
	block := offset / inputBlock
	count := min(inputBlock, p.Progress.Total-block*inputBlock)
	var buf *[inputBlock]json.RawMessage

	select {
	case buf = <-inputBuffers:
	default:
		buf = new([inputBlock]json.RawMessage)
	}

	page := itemBlock{Items: buf[:0]}

	if err := n.readPage(s.tx.ReadPage, p.First+uint64(block), &page); err != nil {
		return err
	}

	items := page.Items

	if page.Parent != t.ID || page.Offset != block*inputBlock ||
		len(items) != count {
		return ErrCorruptState
	}

	start := offset % inputBlock
	end := min(start+eachWindow, len(items))
	s.openItems(t, offset, items[start:end], now)
	clear(buf[start:end])

	// Retain at most 64 KiB of raw values per block.
	for i, item := range buf {
		if cap(item) > 256 {
			buf[i] = nil
		}
	}

	select {
	case inputBuffers <- buf:
	default:
	}

	return nil
}

// Regular first-attempt results share the same task metadata. Keep the
// complete task array for retries, effects, signals and other exceptions.
type resultBlock struct {
	Parent  string
	Offset  int
	Inputs  []json.RawMessage
	Outputs []json.RawMessage
}

func archivedWindow(parent string, offset int, tasks []*taskState) any {
	for _, c := range tasks {
		if c.Phase != success || !c.Started || len(c.Input) == 0 || len(c.Output) == 0 ||
			c.Token != 1 || c.Attempt != 1 || c.Revision != 2 || c.RetryBase != 0 || c.Problem != nil ||
			len(c.Effects)+len(c.Signals)+len(c.WaitDeadlines)+len(c.Timers) != 0 {
			return tasks
		}
	}

	page := resultBlock{
		Parent: parent, Offset: offset,
		Inputs:  make([]json.RawMessage, len(tasks)),
		Outputs: make([]json.RawMessage, len(tasks)),
	}

	for i, c := range tasks {
		page.Inputs[i], page.Outputs[i] = c.Input, c.Output
	}

	return page
}

type archivedPage struct {
	resultBlock

	tasks []taskState
}

func (p *archivedPage) UnmarshalJSON(data []byte) error {
	// Keep the slices for the next window but never inherit absent fields.
	p.resultBlock = resultBlock{Offset: -1, Inputs: p.Inputs[:0], Outputs: p.Outputs[:0]}
	clear(p.tasks)
	p.tasks = p.tasks[:0]

	if data[0] == '[' {
		return json.Unmarshal(data, &p.tasks)
	}

	return json.Unmarshal(data, &p.resultBlock)
}

func (n *Node) sealItems(s *runState, t *taskState) error {
	p := t.Pages
	next := min(p.Progress.Total, p.Progress.Done+eachWindow)
	p.Progress.Done += t.part * t.width()
	tasks := make([]*taskState, 0, len(t.Children))

	for _, id := range t.Children {
		c := s.Tasks[id]
		tasks = append(tasks, c)

		if c.Phase != success || c.Attempt != 1 {
			if p.Progress.Exceptions == nil {
				p.Progress.Exceptions = map[int]StepStatus{}
			}

			st := StepStatus{State: string(c.Phase), Attempt: c.Attempt, AfterSuccess: c.After}

			if c.Problem != nil {
				st.Code = c.Problem.Code
			}

			p.Progress.Exceptions[p.Progress.Done] = st
		}

		p.Progress.Done++
		delete(s.Tasks, id)
	}

	window := archivedWindow(t.ID, p.Progress.Done-len(tasks), tasks)
	p.Progress.Done = next
	data, err := marshalState(window, n.cfg.MaxStateBytes, "relay: result page exceeds state limit")
	if err != nil {
		return err
	}

	id := s.tx.AppendPage(data)
	index := p.pageCount() - 1

	if index == 0 || p.pageID(index) != id {
		p.History = append(p.History, pageRun{Index: index, First: id})
	}

	t.Children = nil

	return nil
}

func (n *Node) readHistory(read func(uint64) ([]byte, error), t *taskState, index int, page *archivedPage) error {
	p := t.Pages

	if index < 0 || index >= p.pageCount() {
		return ErrCorruptState
	}

	if err := n.readPage(read, p.pageID(index), page); err != nil {
		return err
	}

	offset := index * eachWindow
	start, end := t.bounds(min(eachWindow, p.Progress.Done-offset))
	offset += start
	count := end - start

	if page.Parent != "" {
		if page.Parent != t.ID || page.Offset != offset || len(page.Inputs) != count || len(page.Outputs) != count {
			return ErrCorruptState
		}

		return nil
	}

	if len(page.tasks) != count {
		return ErrCorruptState
	}

	for i := range page.tasks {
		c := &page.tasks[i]

		if c.ID != itemID(t.ID, offset+i) || c.Parent != t.ID || c.Node != t.Node || c.After != t.After ||
			c.Undo || !c.Phase.terminal() || c.Effects == nil || (c.Phase == success && len(c.Output) == 0) {
			return ErrCorruptState
		}

		for _, e := range c.Effects {
			if e == nil {
				return ErrCorruptState
			}
		}
	}

	return nil
}

// Materialize only the item needed for inspection, signals or compensation.
func (p *archivedPage) taskAt(parent *taskState, i int) *taskState {
	if p.Parent == "" {
		return &p.tasks[i]
	}

	return &taskState{
		ID: itemID(p.Parent, p.Offset+i), Node: parent.Node, Parent: p.Parent, After: parent.After,
		Phase: success, Started: true, Token: 1, Attempt: 1, Revision: 2,
		Input: p.Inputs[i], Output: p.Outputs[i],
	}
}

func (s *runState) windowResult(t *taskState) (bool, *Failure) {
	p := t.Pages
	var failed *Failure

	if p != nil {
		failed = p.Failure
	}

	complete := true
	t.Problem = failed

	for _, id := range t.Children {
		c := s.Tasks[id]
		if !c.Phase.terminal() {
			complete = false
		} else if c.Phase != success && failed == nil {
			failed = c.Problem
			if failed == nil {
				failed = &Failure{Kind: Rejected, Code: "group_failed"}
			}
		}

		if c.Phase != success && failurePriority(c.Problem) > failurePriority(t.Problem) {
			t.Problem = c.Problem
		}
	}

	return complete, failed
}

// The caller alone sees the sum of results from independent partitions.
func (t *taskState) assemblyPaused() bool {
	return t.Phase == attention && t.Command != "" && t.Operation == nil && t.Problem != nil &&
		t.Problem.Code == "fanout_result_limit"
}

func (n *Node) advanceEach(s *runState, t *taskState, now int64) (bool, error) {
	p := t.Pages
	complete, failed := s.windowResult(t)
	changed := t.childrenChanged
	t.childrenChanged = false

	if !complete {
		if changed {
			n.progress(s, t, now)
		}

		return false, nil
	}

	if t.Command != "" && failed == nil {
		count := len(t.Children)

		if p != nil {
			count = p.Progress.Total
		}

		if t.ResultBytes+count+1 > n.cfg.MaxMessageBytes-n.cfg.MaxMessageBytes/4 {
			if s.Stopping {
				n.finish(s, t, skipped, nil, &Failure{Kind: Rejected, Code: "cancelled_before_start"}, now)

				return true, nil
			}

			n.parkTask(s, t, "fanout_result_limit", now)

			return true, nil
		}
	}

	if p != nil {
		if err := n.sealItems(s, t); err != nil {
			return false, err
		}

		p.Failure = failed

		if p.Progress.Done < p.Progress.Total {
			if !s.stopping(t) {
				t.Command = ""

				if err := n.nextItems(s, t, now); err != nil {
					return false, err
				}

				n.progress(s, t, now)

				return true, nil
			}

			if failed == nil {
				failed = &Failure{Kind: Rejected, Code: "cancelled_before_start"}
			}
		}
	}

	if failed != nil {
		n.finish(s, t, rejected, nil, failed, now)

		return true, nil
	}

	if p != nil && s.usePageOutput(t) {
		p.OutputInPages = true
		n.finish(s, t, success, nil, nil, now)

		return true, nil
	}

	out, err := n.eachResult(s, t)
	if err != nil {
		return false, err
	}

	n.finish(s, t, success, out, nil, now)

	return true, nil
}

// A direct local consumer can read immutable history once per attempt.
// Retain normal bindings for messages, compensation, expressions and the
// public workflow result. No caller state transition needs a second copy.
func (s *runState) usePageOutput(group *taskState) bool {
	if s.Manifest == nil || group.ID == s.Manifest.Result || group.Pages.Progress.Done != group.Pages.Progress.Total {
		return false
	}

	for _, spec := range s.Manifest.Nodes {
		if spec.ID == group.ID && spec.Operation.Reversible {
			return false
		}

		if !slices.Contains(spec.Dependencies, group.ID) {
			continue
		}

		if spec.Each || spec.Operation.Service != s.Origin || spec.Operation.Reversible ||
			spec.Input.Node != group.ID || len(spec.Input.Path) != 0 {
			return false
		}
	}

	return true
}

func (s *runState) pageSource(task *taskState) *taskState {
	if s.Manifest == nil || task.Parent != "" || task.Undo {
		return nil
	}

	spec, ok := s.Manifest.node(task.Node)

	if !ok {
		return nil
	}

	group := s.Tasks[spec.Input.Node]

	if group == nil || group.Pages == nil || !group.Pages.OutputInPages {
		return nil
	}

	return group
}

// Each value is already JSON. Keep only the current page and the final
// array live. Check the byte count recorded by finish before returning it.
func (n *Node) eachResult(s *runState, t *taskState) (json.RawMessage, error) {
	count := len(t.Children)

	if t.Pages != nil {
		count = t.Pages.Progress.Total
	}

	if count == 0 {
		return json.RawMessage("[]"), nil
	}

	if t.ResultBytes < count || t.ResultBytes > n.cfg.MaxMessageBytes-count-1 {
		return nil, ErrCorruptState
	}

	size := t.ResultBytes + count + 1
	out := make(json.RawMessage, 1, size)
	out[0] = '['
	add := func(value json.RawMessage) {
		if len(out) > 1 {
			out = append(out, ',')
		}

		out = append(out, value...)
	}

	if p := t.Pages; p != nil {
		var page archivedPage

		for i := range p.pageCount() {
			if err := n.readHistory(s.tx.ReadPage, t, i, &page); err != nil {
				return nil, err
			}

			for _, output := range page.Outputs {
				add(output)
			}

			for j := range page.tasks {
				if page.tasks[j].Phase != success {
					return nil, ErrCorruptState
				}

				add(page.tasks[j].Output)
			}

			if len(out) >= size {
				return nil, ErrCorruptState
			}
		}
	} else {
		for _, id := range t.Children {
			value := s.Tasks[id].Output

			if len(value) == 0 {
				return nil, ErrCorruptState
			}

			add(value)
		}
	}

	if len(out) != size-1 {
		return nil, ErrCorruptState
	}

	return append(out, ']'), nil
}

// A signal or compensation may address a child outside the active window.
func (n *Node) findItem(s *runState, id string) (*taskState, error) {
	if t := s.Tasks[id]; t != nil {
		return t, nil
	}

	parent, suffix, ok := strings.Cut(id, "/item/")
	t := s.Tasks[parent]
	i, err := strconv.Atoi(suffix)

	if !ok || err != nil || i < 0 || t == nil || t.Pages == nil || i >= t.Pages.Progress.Total ||
		itemID(parent, i) != id {
		return nil, store.ErrNotFound
	}

	p := t.Pages

	if t.width() != 0 && i%eachWindow/t.width() != t.part {
		return nil, store.ErrNotFound
	}

	if i < p.Progress.Done {
		var page archivedPage

		if err := n.readHistory(s.tx.ReadPage, t, i/eachWindow, &page); err != nil {
			return nil, err
		}

		return page.taskAt(t, i%eachWindow-t.part*t.width()), nil
	}

	child := newTask(id, parent, t.After)
	child.Parent = parent

	if t.Phase.terminal() {
		child.Phase = skipped
	}

	if signals := p.Signals[id]; signals != nil {
		child.Signals = signals
	}

	return child, nil
}
