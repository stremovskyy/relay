package relay

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	memoryTransport "github.com/stremovskyy/relay/transport/memory"
)

func TestResumeRechecksFanoutBeforeExecutingItems(t *testing.T) {
	ctx := context.Background()
	op := NewOperation[int, int]("worker", "double").ReadOnly()
	w := MustDefine("resume-collection", "v1", func(b *Builder, in Ref[[]int]) Plan[[]int] {
		return Plan[[]int]{Result: Each(b, op, in)}
	})
	var calls []int
	svc := NewService("worker")
	op.On(svc).Bind(func(_ Call, in int) (int, error) {
		calls = append(calls, in)

		return 2 * in, nil
	})
	c := newCluster(t, []Definition{w}, svc)
	n := c.nodes[0]
	n.cfg.MaxFanout = 1
	run, err := registered(t, n, w).ForTenant("tenant").WithKey("items").WithInput([]int{3, 7}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	step := w.Definition().Result

	if err := n.Resume(ctx, run.Tenant, run.ID, step); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 3)

	if s, err := run.Snapshot(ctx); err != nil || s.State != RequiresAttention || s.Code != "fanout_limit" ||
		len(calls) != 0 {
		t.Fatalf("resume bypassed fanout limit: snapshot=%+v calls=%v err=%v", s, calls, err)
	}

	// A compatible worker with a larger limit can expand the original array.
	cfg := n.cfg
	cfg.MaxFanout = 2
	c.nodes[0], err = NewNode(cfg).Service(svc).Build()
	if err != nil {
		t.Fatal(err)
	}

	if err := c.nodes[0].Resume(ctx, run.Tenant, run.ID, step); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 5)

	if s, err := run.Snapshot(ctx); err != nil || s.State != Succeeded || string(s.Result) != "[6,14]" ||
		!slices.Equal(calls, []int{3, 7}) {
		t.Fatalf("snapshot=%+v calls=%v err=%v", s, calls, err)
	}
}

func TestResumeRechecksMissingBinding(t *testing.T) {
	ctx := context.Background()
	type request struct {
		Name string `json:"name,omitempty"`
	}
	op := NewOperation[string, string]("worker", "name")
	w := MustDefine("missing-binding", "v1", func(b *Builder, in Ref[request]) Plan[string] {
		return Plan[string]{Result: CallTask(b, op, Field[request, string](in, "name"))}
	})
	workerService := NewService("worker")
	op.On(workerService).Bind(func(Call, string) (string, error) {
		t.Error("handler received unbound input")

		return "", nil
	})
	c := newCluster(t, []Definition{w}, workerService)
	run, err := registered(t, c.nodes[0], w).ForTenant("t").WithKey("k").WithInput(request{}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if err := c.nodes[0].Resume(ctx, run.Tenant, run.ID, w.Definition().Result); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 3)

	if s, err := run.Snapshot(ctx); err != nil || s.State != RequiresAttention || s.Code != "invalid_input_binding" ||
		s.Steps[w.Definition().Result].Attempt != 0 {
		t.Fatalf("snapshot=%+v err=%v", s, err)
	}
}

func TestObjectProjectionAndEmptyObjectSurvivePlanCloning(t *testing.T) {
	ctx := context.Background()
	seed := NewOperation[Unit, string]("worker", "seed").ReadOnly()
	use := NewOperation[string, string]("worker", "use").ReadOnly()
	w := MustDefine("project-object", "v1", func(b *Builder, in Ref[string]) Plan[string] {
		first := CallTask(b, seed, Object[Unit](b, nil))
		obj := Object[pair](b, map[string]Action{"left": first, "right": in})

		return Plan[string]{Result: CallTask(b, use, Field[pair, string](obj, "left"))}
	})
	workerService := NewService("worker")
	seed.On(workerService).Bind(func(Call, Unit) (string, error) { return "selected", nil })
	use.On(workerService).Bind(func(_ Call, in string) (string, error) { return in, nil })
	c := newCluster(t, []Definition{w}, workerService)
	run, err := registered(t, c.nodes[0], w).ForTenant("t").WithKey("k").WithInput("other").Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 5)

	if s, err := run.Snapshot(ctx); err != nil || s.State != Succeeded || string(s.Result) != `"selected"` {
		t.Fatalf("snapshot=%+v err=%v", s, err)
	}
}

func TestDelayedUndoProgressCannotClearAttention(t *testing.T) {
	ctx := context.Background()
	create := NewOperation[int, int]("worker", "create").Reversible()
	finish := NewOperation[int, int]("authority", "finish").ReadOnly()
	w := MustDefine("undo-order", "v1", func(b *Builder, in Ref[int]) Plan[int] {
		second := CallTask(b, create, CallTask(b, create, in))

		return Plan[int]{Result: CallTask(b, finish, second), OnFailure: Compensate}
	})
	var undos []int
	worker := NewService("worker")
	create.On(worker).Bind(func(_ Call, in int) (int, error) {
		return in + 1, nil
	}).WithCompensation(func(_ Call, in Compensation[int, int]) (Unit, error) {
		undos = append(undos, in.Input)

		if len(undos) == 1 {
			return Unit{}, Attention("needs_review")
		}

		return Unit{}, nil
	})
	authorityService := NewService("authority")
	finish.On(authorityService).Bind(func(Call, int) (int, error) { return 0, Reject("failed") })
	c := newCluster(t, []Definition{w},
		authorityService,
		worker)
	authority := c.nodes[0]
	var delayed []byte
	c.bus.Filter(func(p memoryTransport.Packet) (int, error) {
		m, err := authority.unpack(p.Body)

		if err == nil && m.Kind == "undo-result" && m.Outcome.Phase == executing {
			delayed = p.Body

			return 0, nil
		}

		return 1, nil
	})
	run, err := registered(t, authority, w).ForTenant("t").WithKey("k").WithInput(1).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 25)

	if s, err := run.Snapshot(ctx); err != nil || s.State != RequiresAttention || delayed == nil {
		t.Fatalf("expected parked compensation, got %+v err=%v", s, err)
	}

	c.bus.Filter(nil)

	if err := authority.Receive(ctx, delayed); err != nil {
		t.Fatal(err)
	}

	if s, err := run.Snapshot(ctx); err != nil || s.State != RequiresAttention ||
		s.Code != "compensation_requires_attention" {
		t.Fatalf("stale progress cleared attention: snapshot=%+v err=%v", s, err)
	}

	step := "undo/" + w.Definition().Nodes[1].ID

	if err := c.nodes[1].Resume(ctx, run.Tenant, run.ID, step); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 25)

	if s, err := run.Snapshot(ctx); err != nil || s.State != Compensated || !slices.Equal(undos, []int{2, 2, 1}) {
		t.Fatalf("snapshot=%+v undos=%v err=%v", s, undos, err)
	}
}

func TestKeyRejectsLossyJSONEncoding(t *testing.T) {
	for _, key := range []struct{ tenant, value string }{{"tenant", "\xff"}, {"\xff", "key"}} {
		if err := validateRequest(key.tenant, key.value); err == nil {
			t.Fatalf("accepted invalid UTF-8 in key %+v", key)
		}
	}
}

func TestDecodeStateRejectsInvalidRecoveryIndexAndChildCycles(t *testing.T) {
	ctx := context.Background()
	op := NewOperation[int, int]("worker", "item").ReadOnly()
	w := MustDefine("corruption", "v1", func(b *Builder, in Ref[[]int]) Plan[[]int] {
		return Plan[[]int]{Result: Each(b, op, in)}
	})
	workerService := NewService("worker")
	op.On(workerService).Bind(func(_ Call, in int) (int, error) { return in, nil })
	c := newCluster(
		t,
		[]Definition{w},
		workerService,
	)
	n := c.nodes[0]
	run, err := registered(t, n, w).ForTenant("t").WithKey("k").WithInput([]int{1}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	row, err := n.cfg.Store.Get(ctx, n.key(run.Tenant, run.ID))
	if err != nil {
		t.Fatal(err)
	}

	for name, mutate := range map[string]func(*runState){
		"negative undo index": func(s *runState) { s.Control.UndoIndex = -1 },
		"orphaned child":      func(s *runState) { s.Tasks[s.Manifest.Result].Children = nil },
		"child cycle": func(s *runState) {
			parent := s.Tasks[s.Manifest.Result]
			parent.Children = []string{parent.ID}
			parent.Parent = parent.ID
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, err := n.decodeState(row)
			if err != nil {
				t.Fatal(err)
			}

			mutate(s)
			bad := row
			bad.Data, err = json.Marshal(s)
			if err != nil {
				t.Fatal(err)
			}

			if _, err := n.decodeState(bad); !errors.Is(err, ErrCorruptState) {
				t.Fatalf("expected corrupt state, got %v", err)
			}
		})
	}
}

func TestEachRemoteDeliveryPreservesCompensationData(t *testing.T) {
	ctx := context.Background()
	item := NewOperation[int, string]("worker", "allocate").Reversible()
	join := NewOperation[[]string, int]("owner", "activate")
	w := MustDefine("batch", "v1", func(b *Builder, in Ref[[]int]) Plan[int] {
		return Plan[int]{Result: CallTask(b, join, Each(b, item, in)), OnFailure: Compensate}
	})
	// Each value fits and the array fits. Two copies of the array do not.
	value := func(i int) string { return strings.Repeat(string(rune('a'+i)), 2048) }
	var undone []int
	var joins int
	worker := NewService("worker")
	item.On(worker).Bind(func(_ Call, i int) (string, error) {
		return value(i), nil
	}).WithCompensation(func(_ Call, undo Compensation[int, string]) (Unit, error) {
		if undo.Output != value(undo.Input) {
			t.Fatal("lost original child result")
		}

		undone = append(undone, undo.Input)

		return Unit{}, nil
	})
	ownerService := NewService("owner")
	join.On(ownerService).Bind(func(_ Call, out []string) (int, error) {
		joins++

		if len(out) != 9 {
			t.Fatalf("delivered %d items", len(out))
		}

		for i := range out {
			if out[i] != value(i) {
				t.Fatalf("wrong output at index %d", i)
			}
		}

		return 0, Reject("unavailable")
	})
	c := newCluster(t, []Definition{w}, worker,
		ownerService)

	for _, n := range c.nodes {
		n.cfg.MaxMessageBytes = 32 << 10
	}

	r, err := registered(t, c.nodes[0], w).ForTenant("tenant").
		WithKey("batch").
		WithInput([]int{0, 1, 2, 3, 4, 5, 6, 7, 8}).
		Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 85)

	if s, err := r.Snapshot(ctx); err != nil || s.State != Compensated || joins != 1 ||
		!slices.Equal(undone, []int{8, 7, 6, 5, 4, 3, 2, 1, 0}) {
		t.Fatalf("state=%s joins=%d undos=%v err=%v", s.State, joins, undone, err)
	}
}

func TestEachResultLimitCanResume(t *testing.T) {
	ctx := context.Background()
	op := NewOperation[int, string]("worker", "item").ReadOnly()
	w := MustDefine("large-group", "v1", func(b *Builder, in Ref[[]int]) Plan[[]string] {
		return Plan[[]string]{Result: Each(b, op, in)}
	})
	var calls [7]int
	workerService := NewService("worker")
	op.On(workerService).Bind(func(_ Call, i int) (string, error) {
		calls[i]++

		return strings.Repeat("x", 500), nil
	})
	c := newCluster(t, []Definition{w}, workerService)
	n := c.nodes[0]
	n.cfg.MaxMessageBytes = 4096
	run, err := registered(t, n, w).ForTenant("tenant").
		WithKey("limit").
		WithInput([]int{0, 1, 2, 3, 4, 5, 6}).
		Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 10)

	if s, err := run.Snapshot(ctx); err != nil || s.State != RequiresAttention || s.Code != "fanout_result_limit" {
		t.Fatalf("snapshot=%+v err=%v", s, err)
	}

	n.cfg.MaxMessageBytes = 8192

	if err := n.Resume(ctx, run.Tenant, run.ID, itemID(w.Definition().Result, 6)); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 3)

	if s, err := run.Snapshot(ctx); err != nil || s.State != Succeeded || calls != [7]int{1, 1, 1, 1, 1, 1, 2} {
		t.Fatalf("state=%s calls=%v err=%v", s.State, calls, err)
	}
}
