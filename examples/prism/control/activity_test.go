package control

import (
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stremovskyy/relay/examples/prism"
)

func TestActivityWindow(t *testing.T) {
	s := sample{At: 1000, Active: 2, History: []byte{0, 0, 0, 3}}
	s.advance(1199)

	if s.At != 1000 || s.History[3] != 3 {
		t.Fatal("lost a short peak within the current interval")
	}

	s.advance(1400)

	if !slices.Equal(s.History, []byte{0, 3, 2, 2}) {
		t.Fatal(s.History)
	}

	s.Active = 0
	s.advance(3400)

	if !slices.Equal(s.History, []byte{0, 0, 0, 0}) {
		t.Fatal("stale activity", s.History)
	}
}

func TestActivityIgnoresLateCompletion(t *testing.T) {
	var a Activity
	done := a.Begin(4, "", "sqrt", 32)
	a.Begin(5, "", "*", 3)()
	done()
	a.Begin(4, "", "+", 16)()
	a.Example(prism.Columns{Frame: 4, Op: "sqrt", A: []float64{9}}, 3)
	id, raw := a.snapshot()
	var got sample

	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}

	if id != 5 || got.Active != 0 || got.Number != nil || got.Calls != 1 || got.Items["*"] != 3 ||
		len(got.Items) != 1 ||
		slices.Max(got.History) != 1 {
		t.Fatalf("%+v", got)
	}

	if _, again := a.snapshot(); again != nil {
		t.Fatal("republished idle worker")
	}
}

func TestActivityConcurrentLanes(t *testing.T) {
	var a Activity
	var group, started sync.WaitGroup
	resume := make(chan struct{})
	const n = 8
	started.Add(n)

	for range n {
		group.Go(func() {
			defer a.Begin(1, "", "+", 17)()

			started.Done()
			<-resume
			a.Example(prism.Columns{Frame: 1, Op: "+", A: []float64{2}, B: []float64{3}}, 5)
		})
	}

	started.Wait()
	_, raw := a.snapshot()
	close(resume)
	group.Wait()
	var busy sample

	if err := json.Unmarshal(raw, &busy); err != nil {
		t.Fatal(err)
	}

	if busy.Active != n || busy.Peak != n || busy.Calls != n || busy.Items["+"] != n*17 {
		t.Fatal(busy)
	}

	if _, raw := a.snapshot(); raw == nil || a.data.Active != 0 || a.data.Number.Value != 5 {
		t.Fatal(a.data)
	}
}

func TestChildWaitAccounting(t *testing.T) {
	var a Activity
	finish := a.Begin(1, "parent", "expose", 1)
	done := a.Wait(1, "child")
	a.updated = a.updated.Add(-time.Second)
	_, raw := a.snapshot()
	var active sample

	if err := json.Unmarshal(raw, &active); err != nil {
		t.Fatal(err)
	}

	if active.Runs["parent"] != 1 || len(active.Waiting) != 1 || active.Waits != 1 || active.WaitMicros < 1e6 ||
		active.WaitMicros > active.BusyMicros {
		t.Fatal(active)
	}

	done()
	finish()

	if len(a.data.Runs) != 0 || len(a.data.Waiting) != 0 {
		t.Fatal("leaked run after return")
	}

	endOld := a.Begin(1, "old", "expose", 1)
	endWait := a.Wait(1, "old-child")
	a.Begin(2, "new", "expose", 1)()
	endWait()
	endOld()

	if a.data.Waits != 0 || len(a.data.Waiting) != 0 || a.data.WaitMicros != 0 {
		t.Fatal(a.data)
	}
}
