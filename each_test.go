package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
)

func numberedItems(n int) []int {
	items := make([]int, n)

	for i := range items {
		items[i] = i
	}

	return items
}

func TestEachPagesRestartSignalsAndReplay(t *testing.T) {
	ctx := context.Background()
	items := numberedItems(2*eachWindow + 3)
	calls := make([]int, len(items))
	handler := func(c Call, i int) (int, error) {
		calls[i]++

		if i == eachWindow && calls[i] == 1 {
			return 0, Attention("paused")
		}

		if i == len(items)-1 {
			return Await[int](c, "result", time.Minute)
		}

		return i, nil
	}
	c, w := batchWorker(t, handler)
	n := c.nodes[0]
	key := "pages"
	r, err := registered(t, n, w).ForTenant("tenant").WithKey(key).WithInput(items).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	parent := w.Definition().Result
	last := itemID(parent, len(items)-1)
	signal := func(v int) error { return n.Signal(ctx, r.Tenant, r.ID, last, "result", "callback", v) }

	if err := signal(len(items) - 1); err != nil {
		t.Fatal(err)
	}

	c.pump(t, len(items))
	row, err := n.cfg.Store.Get(ctx, n.key(r.Tenant, r.ID))
	if err != nil {
		t.Fatal(err)
	}

	s, err := n.decodeState(row)
	if err != nil {
		t.Fatal(err)
	}

	if len(s.Tasks) != eachWindow+1 || s.Tasks[parent].Pages.Progress.Done != eachWindow || row.PageCount != 3 ||
		s.Input != nil {
		t.Fatalf("live=%d pages=%d", len(s.Tasks), row.PageCount)
	}

	view, err := n.Inspect(ctx, r.Tenant, r.ID)

	if err != nil || view.Snapshot.State != RequiresAttention || view.Snapshot.Code != "paused" ||
		view.Steps[itemID(parent, 0)].State != string(
			success,
		) || view.Steps[last].State != string(waiting) || calls[len(items)-1] != 0 {
		t.Fatalf("snapshot=%s err=%v calls=%v", view.Snapshot.State, err, calls)
	}

	restarted, _ := batchWorker(t, handler)
	worker := restarted.nodes[0]
	worker.cfg.Store = n.cfg.Store
	replay, err := registered(t, worker, w).ForTenant("tenant").WithKey(key).WithInput(items).Submit(ctx)

	if err != nil || replay.ID != r.ID {
		t.Fatal("changed identity", err)
	}

	if err = worker.Resume(ctx, r.Tenant, r.ID, itemID(parent, eachWindow)); err != nil {
		t.Fatal(err)
	}

	restarted.pump(t, len(items))
	snap, err := r.Snapshot(ctx)

	if err != nil || snap.State != Succeeded || len(snap.Steps) != len(items)+1 ||
		snap.Steps[itemID(parent, eachWindow)].Attempt != 2 {
		t.Fatalf("snapshot=%s steps=%d err=%v", snap.State, len(snap.Steps), err)
	}

	got, err := replay.Wait(ctx)

	if err != nil || !slices.Equal(got, items) {
		t.Fatalf("got=%v err=%v", got, err)
	}

	for i, count := range calls {
		if count != 1 && i != eachWindow || i == eachWindow && count != 2 {
			t.Fatalf("calls=%v", calls)
		}
	}

	if err = signal(len(items) - 1); err != nil {
		t.Fatal(err)
	}

	if err = signal(999); !errors.Is(err, ErrConflict) {
		t.Fatal("conflicting replay", err)
	}

	if err = n.Signal(ctx, r.Tenant, r.ID, itemID(parent, 0), "other", "late", 1); !errors.Is(err, ErrTooLate) {
		t.Fatal(err)
	}
}

func TestEachPagesCancelSkipsFutureAndReversesCommitted(t *testing.T) {
	ctx := context.Background()
	op := NewOperation[int, int]("worker", "reserve").Reversible()
	w := MustDefine("paged", "v1", func(b *Builder, in Ref[[]int]) Plan[[]int] {
		return Plan[[]int]{Result: Each(b, op, in), OnFailure: Compensate}
	})
	var calls, undo []int
	worker := NewService("worker")
	op.On(worker).Bind(func(_ Call, i int) (int, error) {
		calls = append(calls, i)

		return i + 1, nil
	}).WithCompensation(func(_ Call, u Compensation[int, int]) (Unit, error) {
		if u.Output != u.Input+1 || u.OriginalStep != itemID(w.Definition().Result, u.Input) {
			t.Fatal("wrong archived step", u)
		}

		undo = append(undo, u.Input)

		return Unit{}, nil
	})
	c := newCluster(t, []Definition{w}, worker)
	r, err := registered(t, c.nodes[0], w).ForTenant("t").
		WithKey("stop").
		WithInput(numberedItems(3 * eachWindow)).
		Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, eachWindow+2)

	if err = r.Cancel(ctx); err != nil {
		t.Fatal(err)
	}

	c.pump(t, eachWindow+5)
	snap, err := r.Snapshot(ctx)

	if err != nil || snap.State != Compensated || len(calls) != eachWindow+2 ||
		snap.Steps[itemID(w.Definition().Result, 2*eachWindow)].State != string(skipped) {
		t.Fatalf("snapshot=%s calls=%v undo=%v err=%v", snap.State, calls, undo, err)
	}

	status, err := r.Status(ctx)

	if err != nil || status.State != Compensated || status.ItemsTotal != 3*eachWindow ||
		status.ItemsCompleted != status.ItemsTotal {
		t.Fatal("settled collection", status, err)
	}

	raw, err := r.ExportDiagnostics(ctx)
	var report diagnosticReport

	if err != nil || json.Unmarshal(raw, &report) != nil || report.Compensation.States[success] != len(calls) ||
		report.Main.States[skipped] != 3*eachWindow-len(calls) {
		t.Fatalf("recovery report %s: %v", raw, err)
	}

	slices.Reverse(calls)

	if !slices.Equal(calls, undo) {
		t.Fatalf("undo=%v want=%v", undo, calls)
	}
}

func TestEachPagesRemoteRejectionAndRecovery(t *testing.T) {
	ctx := context.Background()
	item := NewOperation[int, int]("worker", "reserve").Reversible()
	join := NewOperation[[]int, int]("owner", "join").ReadOnly()
	w := MustDefine("paged", "v1", func(b *Builder, in Ref[[]int]) Plan[int] {
		return Plan[int]{Result: CallTask(b, join, Each(b, item, in)), OnFailure: Compensate}
	})
	var undo []int
	worker := NewService("worker")
	item.On(worker).Bind(func(_ Call, i int) (int, error) {
		if i == 1 {
			return 0, Reject("refused")
		}

		return i + 1, nil
	}).WithCompensation(func(_ Call, u Compensation[int, int]) (Unit, error) {
		if u.Output != u.Input+1 {
			t.Fatal(u)
		}

		undo = append(undo, u.Input)

		return Unit{}, nil
	})
	ownerService := NewService("owner")
	join.On(ownerService).Bind(func(Call, []int) (int, error) {
		t.Fatal("joined a failed collection")

		return 0, nil
	})
	c := newCluster(
		t,
		nil,
		ownerService,
		worker,
	)
	input := numberedItems(eachWindow + 2)
	r, err := registered(t, c.nodes[0], w).ForTenant("t").WithKey("remote").WithInput(input).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 8*len(input))
	snap, err := r.Snapshot(ctx)
	parent := w.Definition().Nodes[0].ID

	if err != nil || snap.State != Compensated || snap.Steps[itemID(parent, 1)].Code != "refused" ||
		snap.Steps[itemID(parent, eachWindow)].State != string(success) {
		t.Fatalf("state=%v steps=%v err=%v", snap.State, snap.Steps, err)
	}

	status, err := r.Status(ctx)

	if err != nil || status.State != Compensated || status.ItemsTotal != len(input) ||
		status.ItemsCompleted != len(input) {
		t.Fatalf("status=%+v err=%v", status, err)
	}

	want := slices.Delete(input, 1, 2)
	slices.Reverse(want)

	if !slices.Equal(undo, want) {
		t.Fatalf("undo=%v want=%v", undo, want)
	}
}

func TestEachPagesResultLimitAndCorruptHistory(t *testing.T) {
	ctx := context.Background()
	op := NewOperation[int, string]("worker", "text").ReadOnly()
	w := MustDefine("paged", "v1", func(b *Builder, in Ref[[]int]) Plan[[]string] {
		return Plan[[]string]{Result: Each(b, op, in)}
	})
	workerService := NewService("worker")
	op.On(workerService).Bind(func(Call, int) (string, error) { return strings.Repeat("x", 92), nil })
	c := newCluster(
		t,
		[]Definition{w},
		workerService,
	)
	n := c.nodes[0]
	n.cfg.MaxMessageBytes = 4096
	r, err := registered(t, n, w).ForTenant("t").WithKey("limit").WithInput(numberedItems(eachWindow + 1)).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, eachWindow+2)
	snap, err := r.Snapshot(ctx)

	if err != nil || snap.State != RequiresAttention || snap.Code != "fanout_result_limit" {
		t.Fatalf("%s %s %v", snap.State, snap.Code, err)
	}

	n.cfg.MaxMessageBytes = 8192

	if err = n.Resume(ctx, r.Tenant, r.ID, itemID(w.Definition().Result, eachWindow)); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 1)

	if snap, err = r.Snapshot(ctx); err != nil || snap.State != Succeeded {
		t.Fatal(snap.State, err)
	}

	row, err := n.cfg.Store.Get(ctx, n.key(r.Tenant, r.ID))
	if err != nil {
		t.Fatal(err)
	}

	s, err := n.decodeState(row)
	if err != nil {
		t.Fatal(err)
	}

	s.Tasks[w.Definition().Result].Pages.History[0].First = row.PageCount + 1
	row.Data, err = n.encodeState(s)
	if err != nil {
		t.Fatal(err)
	}

	if _, err = n.decodeState(row); !errors.Is(err, ErrCorruptState) {
		t.Fatal("accepted invalid page reference", err)
	}
}

func TestEachPagesCommitFailureKeepsPreviousWindow(t *testing.T) {
	ctx := context.Background()
	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	r, err := registered(t, n, w).ForTenant("t").
		WithKey("rollback").
		WithInput(numberedItems(eachWindow + 1)).
		Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(r.Tenant, r.ID)
	abort := errors.New("abort")
	err = n.cfg.Store.Update(ctx, key, func(tx store.Transaction) error {
		s, err := n.decodeState(*tx.Record())
		if err != nil {
			return err
		}

		s.tx = tx
		group := s.Tasks[w.Definition().Result]

		for _, id := range group.Children {
			n.finish(s, s.Tasks[id], success, []byte("1"), nil, tx.Now().UnixMilli())
		}

		if err = n.advance(s, tx.Now().UnixMilli()); err != nil {
			return err
		}

		if group.Pages.Progress.Done != eachWindow {
			t.Fatal("window did not advance")
		}

		tx.Record().Data, err = n.encodeState(s)
		if err != nil {
			return err
		}

		return abort
	})

	if !errors.Is(err, abort) {
		t.Fatal(err)
	}

	row, err := n.cfg.Store.Get(ctx, key)

	if err != nil || row.PageCount != 2 || row.Revision != 1 {
		t.Fatalf("partial commit %+v %v", row, err)
	}

	c.pump(t, eachWindow+2)
	snap, err := r.Snapshot(ctx)

	if err != nil || snap.State != Succeeded {
		t.Fatal(snap.State, err)
	}
}

func TestEachPagesCrossInputBlocksAndClientLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	items := numberedItems(inputBlock + 3)
	n.cfg.MaxFanout = len(items)
	r, err := registered(t, n, w).ForTenant("t").WithKey("blocks").WithInput(items).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	cfg := n.cfg
	cfg.MaxFanout = 0
	reader, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}

	run := Get[[]int](reader, r.Tenant, r.ID)

	for {
		view, err := run.Snapshot(ctx)

		if err != nil || len(view.Steps) != len(items)+1 {
			t.Fatal(view.State, len(view.Steps), err)
		}

		if view.State == Succeeded {
			break
		}

		if err = n.process(ctx, n.key(r.Tenant, r.ID), 8, make(chan int, 8)); err != nil {
			t.Fatal(err)
		}
	}

	out, err := run.Wait(ctx)

	if err != nil || !slices.Equal(out, items) {
		t.Fatal("wrong input block", err)
	}
}

func TestEachInterleavedHistory(t *testing.T) {
	p := &eachPages{
		First:    1,
		Progress: itemProgress{Done: 3 * eachWindow, Total: 4 * eachWindow},
		History:  []pageRun{{0, 3}, {2, 8}},
	}
	group := &taskState{Pages: p, Phase: grouping, Children: make([]string, eachWindow)}

	if !group.validPages(8, 256) || p.pageID(0) != 3 || p.pageID(1) != 4 || p.pageID(2) != 8 {
		t.Fatal("interleaved pages")
	}

	p.History[1].First = 4

	if group.validPages(8, 256) {
		t.Fatal("overlapping ranges")
	}
}

func TestEachHistoryRejectsMissingResultAfterReuse(t *testing.T) {
	c, _ := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	parent := newTask("items", "items", false)
	parent.Pages = &eachPages{
		History:  []pageRun{{Index: 0, First: 1}},
		Progress: itemProgress{Total: eachWindow + 1, Done: eachWindow + 1},
	}
	read := func(page uint64) ([]byte, error) {
		var archived []*taskState

		for i := int(page-1) * eachWindow; i < min(int(page)*eachWindow, eachWindow+1); i++ {
			task := newTask(itemID(parent.ID, i), parent.Node, false)
			task.Parent = parent.ID
			task.Phase = success

			if page == 1 {
				task.Output = []byte("42")
			}

			archived = append(archived, task)
		}

		return json.Marshal(archived)
	}
	n := c.nodes[0]
	var page archivedPage
	err := n.readHistory(read, parent, 0, &page)
	if err != nil {
		t.Fatal(err)
	}

	if err = n.readHistory(read, parent, 1, &page); !errors.Is(err, ErrCorruptState) {
		t.Fatalf("inherited output from previous window: %v", err)
	}
}

func TestEachInputBuffersAcrossRuns(t *testing.T) {
	c, _ := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	var retained []json.RawMessage
	var want []string

	// Hold each window while other transactions decode the same indices.
	// The last one crosses a block boundary and has a partial window.
	for i := range cap(inputBuffers) + 2 {
		offset := eachWindow

		if i == cap(inputBuffers)+1 {
			offset = inputBlock
		}

		items := make([]json.RawMessage, inputBlock+3)

		for j := range items {
			items[j] = json.RawMessage(strconv.Itoa(1000*i + j))
		}

		key := n.key("tenant", strconv.Itoa(i))
		err := n.cfg.Store.Update(context.Background(), key, func(tx store.Transaction) error {
			s := &runState{tx: tx, Tasks: map[string]*taskState{}}
			group := newTask("items", "items", false)

			if err := n.startEach(s, group, items, 0); err != nil {
				return err
			}

			group.Pages.Progress.Done = offset

			if err := n.nextItems(s, group, 0); err != nil {
				return err
			}

			for j, id := range group.Children {
				retained = append(retained, s.Tasks[id].Input)
				want = append(want, string(items[offset+j]))
			}

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	if len(retained) != (cap(inputBuffers)+1)*eachWindow+3 {
		t.Fatal(len(retained))
	}

	for i, raw := range retained {
		if string(raw) != want[i] {
			t.Fatalf("item %d changed to %s, want %s", i, raw, want[i])
		}
	}
}

func TestEachItemIDsPreservePadding(t *testing.T) {
	for _, i := range []int{0, 9, 10, 255, 256, 65535, 999999, 1000000} {
		if got, want := itemID("items", i), fmt.Sprintf("items/item/%06d", i); got != want {
			t.Fatalf("got %s want %s", got, want)
		}
	}
}

func TestEachCompactResultSurvivesRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	items := numberedItems(eachWindow + 3)
	calls := 0
	handler := func(_ Call, i int) (int, error) {
		calls++

		return i, nil
	}
	c, w := batchWorker(t, handler)
	n := c.nodes[0]
	key := "compact"
	run, err := registered(t, n, w).ForTenant("tenant").WithKey(key).WithInput(items).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, len(items)+1)

	row, err := n.cfg.Store.Get(ctx, n.key(run.Tenant, run.ID))
	if err != nil {
		t.Fatal(err)
	}

	var raw runState

	if err = unmarshalState(row.Data, n.cfg.MaxStateBytes, &raw); err != nil {
		t.Fatal(err)
	}

	id := w.Definition().Result
	group := raw.Tasks[id]

	if len(group.Output) == 0 ||
		len(raw.Snapshot.Result)+len(raw.Outcomes[id].Output)+len(raw.Control.Global[id].Output) != 0 {
		t.Fatal("the root record must store the collection output once")
	}

	var page archivedPage
	read := func(i uint64) ([]byte, error) { return n.cfg.Store.ReadPage(ctx, row.Key, i) }

	for i := range group.Pages.pageCount() {
		if err = n.readHistory(read, group, i, &page); err != nil || page.Parent != id || len(page.tasks) != 0 {
			t.Fatalf("expected compact window %d, got %q: %v", i, page.Parent, err)
		}
	}

	restarted, _ := batchWorker(t, handler)
	owner := restarted.nodes[0]
	owner.cfg.Store = n.cfg.Store
	state, err := owner.decodeState(row)
	if err != nil {
		t.Fatal(err)
	}

	for _, output := range []json.RawMessage{state.Snapshot.Result, state.Outcomes[id].Output, state.Control.Global[id].Output} {
		if !slices.Equal(output, group.Output) {
			t.Fatal("missing projection")
		}
	}

	replay, err := registered(t, owner, w).ForTenant("tenant").WithKey(key).WithInput(items).Submit(ctx)

	if err != nil || replay.ID != run.ID {
		t.Fatal("replay", err)
	}

	got, err := replay.Wait(ctx)

	if err != nil || !slices.Equal(got, items) || calls != len(items) {
		t.Fatalf("result=%v calls=%d err=%v", got, calls, err)
	}

	view, err := owner.Inspect(ctx, run.Tenant, run.ID)

	if err != nil || view.Snapshot.Result != nil || len(view.Steps) != len(items)+1 {
		t.Fatal("inspection", err)
	}

	for i := range items {
		step := view.Steps[itemID(id, i)]

		if step.State != string(success) || step.Attempt != 1 || step.FencingToken != 1 || step.Parent != id {
			t.Fatalf("item %d: %+v", i, step)
		}
	}
}

func TestEachHistoryValidatesCompactWindowAfterReuse(t *testing.T) {
	c, _ := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	group := newTask("items", "items", false)
	group.Pages = &eachPages{
		Progress: itemProgress{Total: eachWindow + 1, Done: eachWindow + 1},
		History:  []pageRun{{Index: 0, First: 1}},
	}
	var page archivedPage
	load := func(data string) error {
		return n.readHistory(func(uint64) ([]byte, error) { return []byte(data), nil }, group, 1, &page)
	}

	// A reservation can be reclaimed without starting a second attempt.
	// Its real fencing token must survive a detailed page between compact ones.
	task := newTask(itemID(group.ID, eachWindow), group.Node, false)
	task.Parent, task.Input, task.Output = group.ID, json.RawMessage("1"), json.RawMessage("2")
	task.Phase, task.Started, task.Token, task.Attempt, task.Revision = success, true, 2, 1, 2
	data, err := json.Marshal(archivedWindow(group.ID, eachWindow, []*taskState{task}))
	if err != nil {
		t.Fatal(err)
	}

	if err = load(string(data)); err != nil {
		t.Fatal(err)
	}

	if got := page.taskAt(group, 0); got.Token != 2 || got.Attempt != 1 {
		t.Fatal(got.Token, got.Attempt)
	}

	for _, bad := range []string{
		`{"Offset":32,"Inputs":[1],"Outputs":[2]}`,
		`{"Parent":"items","Inputs":[1],"Outputs":[2]}`,
		`{"Parent":"other","Offset":32,"Inputs":[1],"Outputs":[2]}`,
		`{"Parent":"items","Offset":32,"Inputs":[],"Outputs":[2]}`,
		`{"Parent":"items","Offset":32,"Inputs":[1]}`,
		`{"Parent":"items","Offset":32,"Inputs":[1],"Outputs":[2,3]}`,
	} {
		if err := load(`{"Parent":"items","Offset":32,"Inputs":[1],"Outputs":[null]}`); err != nil {
			t.Fatal(err)
		}

		if err := load(bad); !errors.Is(err, ErrCorruptState) {
			t.Fatalf("accepted %s: %v", bad, err)
		}
	}
}

func TestEachPagedDependencyAcrossServices(t *testing.T) {
	ctx := context.Background()
	items := numberedItems(eachWindow + 3)
	source := NewOperation[[]int, []int]("source", "items").ReadOnly()
	item := NewOperation[int, int]("worker", "item").ReadOnly()
	join := NewOperation[[]int, int]("owner", "join").ReadOnly()
	w := MustDefine("paged", "v1", func(b *Builder, in Ref[[]int]) Plan[int] {
		return Plan[int]{Result: CallTask(b, join, Each(b, item, CallTask(b, source, in)))}
	})
	workerService := NewService("worker")
	item.On(workerService).Bind(func(_ Call, i int) (int, error) { return i, nil })
	sourceService := NewService("source")
	source.On(sourceService).Bind(func(_ Call, values []int) ([]int, error) { return values, nil })
	ownerService := NewService("owner")
	join.On(ownerService).Bind(func(_ Call, got []int) (int, error) {
		if !slices.Equal(got, items) {
			t.Fatal("missing or reordered dependency", got)
		}

		return len(got), nil
	})
	c := newCluster(
		t, []Definition{w},
		workerService,
		sourceService,
		ownerService,
	)
	run, err := registered(t, c.nodes[0], w).ForTenant("tenant").WithKey("dependency").WithInput(items).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 8*len(items))
	view, err := run.Snapshot(ctx)

	if err != nil || view.State != Succeeded || string(view.Result) != strconv.Itoa(len(items)) {
		t.Fatal(view.State, string(view.Result), err)
	}

	inputID := w.Definition().Nodes[0].ID
	read := func(n *Node) *runState {
		row, err := n.cfg.Store.Get(ctx, n.key(run.Tenant, run.ID))
		if err != nil {
			t.Fatal(err)
		}

		s, err := n.decodeState(row)
		if err != nil {
			t.Fatal(err)
		}

		return s
	}
	dep := read(c.nodes[0]).Outcomes[inputID]
	report := read(c.nodes[0]).Control.Global[inputID]

	for _, worker := range c.nodes[1:] {
		state := read(worker)

		if state.Control != nil || state.Manifest != nil {
			t.Fatal("provider stored the caller's workflow")
		}
	}

	if dep.Phase != success || report.Phase != success || len(dep.Output)+len(report.Output) != 0 {
		t.Fatal("expected status only after the collection consumed the array")
	}
}

func TestEachRetainsDependencyForUnboundConsumer(t *testing.T) {
	input := json.RawMessage("[1,2]")
	s := &runState{
		Manifest: &Manifest{Nodes: []NodeSpec{{ID: "other", Dependencies: []string{"source"}}}},
		Tasks:    map[string]*taskState{"other": newTask("other", "other", false)},
		Outcomes: map[string]outcome{"source": {Phase: success, Output: input}},
	}

	for _, p := range []phase{waiting, attention} {
		s.Tasks["other"].Phase = p
		s.releaseEachInput("source")
		out, err := resolveExpr(s, Expr{Node: "source"})

		if err != nil || !slices.Equal(out, input) {
			t.Fatal(p, err)
		}
	}
}

func TestEachRejectsIncorrectResultSize(t *testing.T) {
	c, _ := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	group := &taskState{Children: []string{"first", "last"}}
	s := &runState{Tasks: map[string]*taskState{
		"first": {Output: json.RawMessage("null")},
		"last":  {Output: json.RawMessage("[]")},
	}}

	for _, size := range []int{-1, 0, 5, 7, c.nodes[0].cfg.MaxMessageBytes} {
		group.ResultBytes = size

		if _, err := c.nodes[0].eachResult(s, group); !errors.Is(err, ErrCorruptState) {
			t.Fatal(size, err)
		}
	}

	group.ResultBytes = 6

	if out, err := c.nodes[0].eachResult(s, group); err != nil || string(out) != "[null,[]]" {
		t.Fatal(string(out), err)
	}
}
