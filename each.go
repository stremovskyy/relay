package relay

import (
	"encoding/json"
	"errors"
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
	Progress itemProgress                      `json:"progress"`
	First    uint64                            `json:"first"`
	History  []pageRun                         `json:"history,omitempty"`
	Failure  *Failure                          `json:"failure,omitempty"`
	Signals  map[string]map[string]signalState `json:"signals,omitempty"`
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

func validGroups(groups map[string]itemProgress, limit int) bool {
	for _, p := range groups {
		if !p.valid(limit) {
			return false
		}
	}

	return true
}

func (t *taskState) validPages(count uint64, limit int) bool {
	p := t.Pages
	g := p.Progress

	if !g.valid(limit) || p.First == 0 || p.First > count || uint64((g.Total-1)/inputBlock) > count-p.First ||
		(len(p.History) == 0) != (g.Done == 0) {
		return false
	}

	last := p.First + uint64((g.Total-1)/inputBlock)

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

	if t.Phase == grouping {
		return g.Done%eachWindow == 0 && g.Done < g.Total && len(t.Children) == min(eachWindow, g.Total-g.Done)
	}

	return t.Phase.terminal() && len(t.Children) == 0 && (t.Phase != success || g.Done == g.Total)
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

func (n *Node) sealItems(s *runState, t *taskState) error {
	p := t.Pages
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

	data, err := marshalState(tasks, n.cfg.MaxStateBytes, "relay: result page exceeds state limit")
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

func (n *Node) history(
	read func(uint64) ([]byte, error),
	t *taskState,
	index int,
	tasks []taskState,
) ([]taskState, error) {
	p := t.Pages

	if index < 0 || index >= p.pageCount() {
		return nil, ErrCorruptState
	}

	// A result scan needs just one window of task metadata. JSON leaves
	// absent fields intact, so clear every slot before decoding the next page.
	if tasks == nil {
		tasks = make([]taskState, 0, eachWindow)
	} else {
		clear(tasks[:cap(tasks)])
	}

	if err := n.readPage(read, p.pageID(index), &tasks); err != nil {
		return nil, err
	}

	offset := index * eachWindow

	if len(tasks) != min(eachWindow, p.Progress.Done-offset) {
		return nil, ErrCorruptState
	}

	for i := range tasks {
		c := &tasks[i]

		if c.ID != itemID(t.ID, offset+i) || c.Parent != t.ID || c.Node != t.Node || c.After != t.After ||
			c.Undo || !c.Phase.terminal() || c.Signals == nil || c.Effects == nil || (c.Phase == success && len(c.Output) == 0) {
			return nil, ErrCorruptState
		}

		for _, e := range c.Effects {
			if e == nil {
				return nil, ErrCorruptState
			}
		}
	}

	return tasks, nil
}

func (n *Node) advanceEach(s *runState, t *taskState, now int64) (bool, error) {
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

	changed := t.childrenChanged
	t.childrenChanged = false

	if !complete {
		if changed {
			n.progress(s, t, now)
		}

		return false, nil
	}

	if p != nil {
		if err := n.sealItems(s, t); err != nil {
			return false, err
		}

		p.Failure = failed

		if p.Progress.Done < p.Progress.Total {
			if !s.stopping(t) {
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

	var outputs []json.RawMessage
	if p != nil {
		outputs = make([]json.RawMessage, 0, p.Progress.Total)
		var tasks []taskState
		var err error

		for i := range p.pageCount() {
			tasks, err = n.history(s.tx.ReadPage, t, i, tasks)
			if err != nil {
				return false, err
			}

			for j := range tasks {
				c := &tasks[j]

				if c.Phase != success {
					return false, ErrCorruptState
				}

				outputs = append(outputs, c.Output)
			}
		}
	} else {
		outputs = make([]json.RawMessage, 0, len(t.Children))

		for _, id := range t.Children {
			outputs = append(outputs, s.Tasks[id].Output)
		}
	}
	out, err := json.Marshal(outputs)
	if err != nil {
		return false, err
	}

	n.finish(s, t, success, out, nil, now)

	return true, nil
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

	if i < p.Progress.Done {
		tasks, err := n.history(s.tx.ReadPage, t, i/eachWindow, nil)
		if err != nil {
			return nil, err
		}

		return &tasks[i%eachWindow], nil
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
