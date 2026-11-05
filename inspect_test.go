package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/stremovskyy/relay/store"
)

type observedJournal struct {
	store.Store

	reads, prefixes, pages int
	pageErr                error
}

func (j *observedJournal) Get(ctx context.Context, k store.Key) (store.Record, error) {
	j.reads++

	return j.Store.Get(ctx, k)
}

func (j *observedJournal) GetPrefix(ctx context.Context, k store.Key, limit int) (store.Record, error) {
	j.prefixes++

	return j.Store.(store.PrefixReader).GetPrefix(ctx, k, limit)
}

func (j *observedJournal) ReadPage(ctx context.Context, k store.Key, id uint64) ([]byte, error) {
	j.pages++

	if j.pageErr != nil {
		return nil, j.pageErr
	}

	return j.Store.ReadPage(ctx, k, id)
}

func TestInspectionPageAcrossWindowsAndRevisions(t *testing.T) {
	ctx := context.Background()
	items := numberedItems(3*eachWindow + 3)
	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	r, err := registered(t, n, w).ForTenant("tenant").WithKey("paged-inspection").WithInput(items).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	initial, err := r.InspectPage(ctx, InspectOptions{})

	if err != nil || len(initial.Steps) != 32 || initial.NextOffset != 32 || initial.Status.ItemsCompleted != 0 ||
		initial.Status.ItemsTotal != len(items) {
		t.Fatal("initial", err, initial.Status)
	}

	c.pump(t, eachWindow+2)

	if _, err = r.InspectPage(ctx, InspectOptions{Offset: initial.NextOffset, Revision: initial.Revision}); !errors.Is(
		err,
		ErrInspectionChanged,
	) {
		t.Fatal(err)
	}

	// A single page spans the sealed window, active items and future items.
	p, err := n.InspectPage(ctx, r.Tenant, r.ID, InspectOptions{Offset: eachWindow, Limit: eachWindow + 2})

	if err != nil || p.Status.ItemsCompleted != eachWindow+2 || len(p.Steps) != eachWindow+2 {
		t.Fatal(err, p.Status)
	}

	if p.Steps[0].State != "succeeded" || p.Steps[1].State != "succeeded" || p.Steps[3].State != "ready" ||
		p.Steps[eachWindow+1].State != "waiting" {
		t.Fatalf("mixed windows %+v", p.Steps)
	}

	c.pump(t, len(items))
	full, err := n.Inspect(ctx, r.Tenant, r.ID)
	if err != nil {
		t.Fatal(err)
	}

	tracked := &observedJournal{Store: n.cfg.Store}
	cfg := n.cfg
	cfg.Store = tracked
	reader, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}

	run := Get[[]int](reader, r.Tenant, r.ID)
	last, err := run.InspectPage(ctx, InspectOptions{Offset: len(items) - 1, Limit: 32})

	if err != nil || tracked.pages != 1 || last.Total != len(items)+1 || last.NextOffset != 0 || len(last.Steps) != 2 {
		t.Fatal("late page", tracked.pages, err)
	}

	parent := w.Definition().Result
	opts := InspectOptions{Limit: 17, Revision: last.Revision}
	seen := 0

	for {
		page, err := run.InspectPage(ctx, opts)

		if err != nil || page.Total != len(full.Steps) || len(page.Steps) == 0 || len(page.Steps) > opts.Limit {
			t.Fatal("page", err)
		}

		for _, step := range page.Steps {
			id := parent

			if seen > 0 {
				id = itemID(parent, seen-1)
			}

			if step.ID != id || !reflect.DeepEqual(step.LocalStep, full.Steps[id]) {
				t.Fatalf("mismatched step %s: %+v", id, step)
			}

			seen++
		}

		if page.NextOffset == 0 {
			break
		}

		if page.NextOffset != seen {
			t.Fatal(page.NextOffset)
		}

		opts.Offset = page.NextOffset
	}

	if seen != len(items)+1 {
		t.Fatal(seen)
	}

	for _, o := range []InspectOptions{{Limit: -1}, {Limit: 257}, {Offset: -1}} {
		if _, err = run.InspectPage(ctx, o); err == nil {
			t.Fatal("accepted", o)
		}
	}

	empty, err := run.InspectPage(ctx, InspectOptions{Offset: math.MaxInt, Limit: 256})

	if err != nil || empty.NextOffset != 0 || len(empty.Steps) != 0 {
		t.Fatal("past end", err)
	}

	tracked.pageErr = store.ErrNotFound

	if _, err = run.InspectPage(ctx, InspectOptions{Offset: 1, Limit: 1}); !errors.Is(err, ErrCorruptState) {
		t.Fatal("missing page", err)
	}

	if _, err = run.InspectPage(ctx, InspectOptions{Limit: 1}); err != nil {
		t.Fatal("read unrelated page", err)
	}

	tracked.pageErr = context.Canceled

	if _, err = run.InspectPage(ctx, InspectOptions{Offset: 1}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestStatusIndexAndRestart(t *testing.T) {
	ctx := context.Background()
	op := NewOperation[int, string]("worker", "output").ReadOnly()
	w := MustDefine("result", "v1", func(b *Builder, in Ref[[]int]) Plan[[]string] {
		return Plan[[]string]{Result: Each(b, op, in)}
	})
	const size = eachWindow + 1
	// Keep the stored result larger than the read limit even after compression.
	value := func(i int) string {
		var v strings.Builder

		for j := range 20 {
			v.WriteString(digest([]byte{byte(i), byte(j)}))
		}

		return v.String()
	}
	workerService := NewService("worker")
	op.On(workerService).Bind(func(_ Call, i int) (string, error) {
		return value(i), nil
	})
	c := newCluster(t, []Definition{w}, workerService)
	n := c.nodes[0]
	r, err := registered(t, n, w).ForTenant("tenant").WithKey("index").WithInput(numberedItems(size)).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, size+1)
	row, err := n.cfg.Store.Get(ctx, n.key(r.Tenant, r.ID))

	if err != nil || len(row.Data) <= statusReadLimit || row.Data[0] != indexedState {
		t.Fatal("large root not indexed", err)
	}

	tracked := &observedJournal{Store: n.cfg.Store}
	cfg := n.cfg
	cfg.Store = tracked
	reader, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}

	run := Get[[]string](reader, r.Tenant, r.ID)
	status, err := run.Status(ctx)

	if err != nil || status.ItemsTotal != size || status.ItemsCompleted != size || status.State != Succeeded ||
		tracked.reads != 0 ||
		tracked.pages != 0 ||
		tracked.prefixes != 1 {
		t.Fatal(status, err, tracked)
	}

	snap, err := run.Snapshot(ctx)

	if err != nil || status.Sequence != snap.Sequence || status.UpdatedAt != snap.UpdatedAt ||
		len(snap.Result) < statusReadLimit {
		t.Fatal("projection", err)
	}

	out, err := run.Wait(ctx)

	if err != nil || len(out) != size || out[0] != value(0) {
		t.Fatal("wait", err)
	}

	// A root written without an index remains readable after a restart.
	_, body, err := splitStatus(row.Data)

	if err != nil || len(body) <= statusReadLimit {
		t.Fatal("expected a large body", err)
	}

	if err = n.cfg.Store.Update(ctx, row.Key, func(tx store.Transaction) error { tx.Record().Data = body; return nil }); err != nil {
		t.Fatal(err)
	}

	if plain, err := run.Status(ctx); err != nil || plain != status {
		t.Fatal("plain root", plain, err)
	}

	if err = n.cfg.Store.Update(ctx, row.Key, func(tx store.Transaction) error { tx.Record().Data = row.Data; return nil }); err != nil {
		t.Fatal(err)
	}

	// Custom journals need only the original Store interface.
	reader.cfg.Store = struct{ store.Store }{n.cfg.Store}
	got, err := run.Status(ctx)

	if err != nil || got != status {
		t.Fatal("fallback", err, got)
	}

	for _, data := range [][]byte{row.Data[:1], row.Data[:statusHeaderSize], bytes.Clone(row.Data)} {
		if len(data) == len(row.Data) {
			data[statusHeaderSize] ^= 1
		}

		if err = n.cfg.Store.Update(ctx, row.Key, func(tx store.Transaction) error { tx.Record().Data = data; return nil }); err != nil {
			t.Fatal(err)
		}

		if _, err = run.Status(ctx); !errors.Is(err, ErrCorruptState) {
			t.Fatal("damaged status accepted", err)
		}

		if _, err = run.Snapshot(ctx); !errors.Is(err, ErrCorruptState) {
			t.Fatal("damaged root accepted", err)
		}
	}
}

func TestDiagnosticsUsesOnlyAllowlistedFields(t *testing.T) {
	ctx := context.Background()
	op := NewOperation[int, int]("privateService", "privateOperation").ReadOnly()
	w := MustDefine(
		"privatePlan",
		"v1",
		func(b *Builder, in Ref[[]int]) Plan[[]int] { return Plan[[]int]{Result: Each(b, op, in)} },
	)
	privateService := NewService("privateService")
	op.On(privateService).Bind(func(call Call, i int) (int, error) {
		if i == 1 && call.Attempt() == 1 {
			return 0, Retry("customer-secret", 0)
		}

		if i == eachWindow {
			return 0, Attention("private-code")
		}

		return i, nil
	})
	c := newCluster(t, []Definition{w}, privateService)
	n := c.nodes[0]
	r, err := registered(t, n, w).ForTenant("private-tenant").
		WithKey("private-key").
		WithInput(numberedItems(2*eachWindow + 1)).
		Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if err = n.Signal(ctx, r.Tenant, r.ID, itemID(w.Definition().Result, 0), "privateSignal", "private-callback", "private-value"); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 3*eachWindow)
	st, err := r.Status(ctx)

	if err != nil || st.State != RequiresAttention || st.Code != "private-code" || st.ItemsCompleted != 2*eachWindow-1 {
		t.Fatal(st, err)
	}

	tracked := &observedJournal{Store: n.cfg.Store, pageErr: errors.New("unexpected page read")}
	n.cfg.Store = tracked
	raw, err := r.ExportDiagnostics(ctx)

	if err != nil || tracked.pages != 0 || tracked.reads != 1 {
		t.Fatal(err, tracked)
	}

	for _, secret := range []string{r.ID, "private", "customer", "worker", "signal", "effects", "token", "created", "updated", "trace", "lease", "result", "/item/", "tenant", "key", "workflow", "timing"} {
		if strings.Contains(strings.ToLower(string(raw)), secret) {
			t.Fatalf("exposed %q in %s", secret, raw)
		}
	}

	var report diagnosticReport

	if err = json.Unmarshal(raw, &report); err != nil || report.State != RequiresAttention || report.Format != 1 ||
		report.Code != "other" ||
		report.Main.Retried != 1 ||
		report.Main.States[success] != 2*eachWindow-1 ||
		report.Main.States[waiting] != 1 ||
		report.Main.States[attention] != 1 ||
		report.Main.Problems["other"] == 0 {
		t.Fatalf("report %s: %v", raw, err)
	}

	repeated, err := n.ExportDiagnostics(ctx, r.Tenant, r.ID)

	if err != nil || !bytes.Equal(raw, repeated) {
		t.Fatal("unstable export", err)
	}

	for _, invalid := range []Run[[]int]{{}, Get[[]int](n, "other", r.ID)} {
		if _, err = invalid.Status(ctx); err == nil {
			t.Fatal("invalid status")
		}

		if _, err = invalid.InspectPage(ctx, InspectOptions{}); err == nil {
			t.Fatal("invalid page")
		}

		if raw, err = invalid.ExportDiagnostics(ctx); err == nil || raw != nil {
			t.Fatal("invalid report")
		}
	}
}

func TestDiagnosticsAfterSuccessIndependent(t *testing.T) {
	ctx := context.Background()
	main := NewOperation[int, int]("worker", "main").ReadOnly()
	notify := NewOperation[int, int]("worker", "notify").ReadOnly()
	w := MustDefine("notify", "v1", func(b *Builder, in Ref[[]int]) Plan[[]int] {
		result := Each(b, main, in)

		return Plan[[]int]{Result: result, AfterSuccess: []Action{Each(b, notify, result)}}
	})
	workerService := NewService("worker")
	main.On(workerService).Bind(func(_ Call, i int) (int, error) { return i, nil })
	notify.On(workerService).Bind(func(_ Call, i int) (int, error) { return 0, Attention("private-notifier") })
	c := newCluster(t, []Definition{w}, workerService)
	r, err := registered(t, c.nodes[0], w).ForTenant("t").WithKey("notify").WithInput(numberedItems(3)).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 10)
	st, err := r.Status(ctx)

	if err != nil || st.State != Succeeded || st.ItemsCompleted != 3 || st.ItemsTotal != 3 {
		t.Fatal(st, err)
	}

	raw, err := r.ExportDiagnostics(ctx)
	var report diagnosticReport

	if err != nil || json.Unmarshal(raw, &report) != nil || report.Main.States[success] != 4 ||
		report.AfterSuccess.States[attention] != 3 || report.State != Succeeded || bytes.Contains(raw, []byte("private")) {
		t.Fatalf("%s: %v", raw, err)
	}

	page, err := r.InspectPage(ctx, InspectOptions{Offset: 3, Limit: 3})

	if err != nil || page.Total != 8 || len(page.Steps) != 3 || page.Steps[0].Parent == "" ||
		page.Steps[1].Parent != "" ||
		page.Steps[2].Parent != page.Steps[1].ID {
		t.Fatal(page, err)
	}
}
