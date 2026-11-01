package relay

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay/security"
)

func TestClientOnlyAcceptanceIsIndependentOfWorkersAndBroker(t *testing.T) {
	flow := paymentWorkflow()
	var calls atomic.Int32
	bindings := basicServices(&calls)
	workers := newCluster(t, []Definition{flow}, bindings...)
	// The client writes to the journal. Only workers need signing keys.
	secret := bytes.Repeat([]byte("k"), 32)
	trusted := map[string]map[string][]byte{}

	for _, binding := range bindings {
		trusted[binding.Name] = map[string][]byte{"key": secret}
	}

	for i, worker := range workers.nodes {
		auth, err := security.NewHMAC(worker.Service(), "key", secret, trusted)
		if err != nil {
			t.Fatal(err)
		}

		cfg := worker.cfg
		cfg.UnsafeDevelopment = false
		cfg.Auth = auth
		workers.nodes[i], err = NewNode(cfg).Service(bindings[i]).Build()
		if err != nil {
			t.Fatal(err)
		}
	}

	c, err := NewClient(
		Config{
			Namespace:   "test",
			Service:     "banker",
			Store:       workers.nodes[0].cfg.Store,
			Definitions: []Definition{flow},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	operation, err := Submit(ctx, c.ForTenant("tenant-a"), flow, "key", testRequest{250})
	if err != nil {
		t.Fatal(err)
	}

	if snapshotTest(t, operation).State != Accepted {
		t.Fatal("acceptance executed the workflow")
	}

	if calls.Load() != 0 {
		t.Fatal("client executed a handler")
	}

	for name, fn := range map[string]func() error{
		"serve":   func() error { return c.Serve(ctx) },
		"tick":    func() error { return c.Tick(ctx) },
		"receive": func() error { return c.Receive(ctx, []byte("{}")) },
	} {
		if e := fn(); !errors.Is(e, ErrClientOnly) {
			t.Errorf("%s=%v", name, e)
		}
	}

	workerCtx, stop := c.ServeAsync(ctx)
	_, waitErr := operation.Wait(workerCtx)

	if !errors.Is(waitErr, context.Canceled) || !errors.Is(context.Cause(workerCtx), ErrClientOnly) {
		t.Fatalf("worker failure did not interrupt the wait: %v, cause: %v", waitErr, context.Cause(workerCtx))
	}

	for range 2 {
		if err := stop(); !errors.Is(err, ErrClientOnly) {
			t.Fatalf("worker error lost on shutdown: %v", err)
		}
	}

	again, err := Submit(ctx, c.ForTenant("tenant-a"), flow, "key", testRequest{250})

	if err != nil || again.ID != operation.ID {
		t.Fatal("idempotent acceptance", err)
	}

	workers.pump(t, 40)
	result, err := operation.Wait(ctx)

	if err != nil || result.Receipt != "receipt" || calls.Load() != 1 {
		t.Fatalf("result=%+v err=%v notifications=%d", result, err, calls.Load())
	}
}

func TestNewNodeInfersServiceAndRejectsMismatches(t *testing.T) {
	service := NewService("worker")
	cluster := newCluster(t, nil, service)
	cfg := cluster.nodes[0].cfg
	cfg.Service = ""

	if _, err := NewNode(cfg).Service(nil).Build(); err == nil {
		t.Fatal("worker accepted a nil service")
	}

	node, err := NewNode(cfg).Service(service).Build()
	if err != nil {
		t.Fatal(err)
	}

	if node.Service() != service.Name {
		t.Fatalf("got service %q, want %q", node.Service(), service.Name)
	}

	if _, err := NewClient(cfg); err == nil {
		t.Fatal("client accepted an empty service")
	}

	cfg.Service = "other"

	if _, err := NewNode(cfg).Service(service).Build(); err == nil {
		t.Fatal("worker ignored an explicit service mismatch")
	}
}

func TestNodeBuilderScopesMultipleWorkflows(t *testing.T) {
	service := NewService("math")
	square := NewOperation[int, int](service, "square").BindFunc(func(n int) int { return n * n }).ReadOnly()
	single := Pipe[int, int]("square").Then(square).MustBuild()
	many := Pipe[[]int, []int]("squares").Each(square).MustBuild()

	cluster := newCluster(t, nil, service)
	cfg := cluster.nodes[0].cfg
	cfg.Definitions = []Definition{single}
	builder := NewNode(cfg).Service(service)
	cfg.Definitions[0] = nil
	first, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}

	node, err := builder.Workflow(many).Build()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := SubmitNew(ctx, first.ForTenant("demo"), many, []int{3}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("earlier node accepted a later workflow: %v", err)
	}

	tenant := node.ForTenant("demo")
	one, err := SubmitNew(ctx, tenant, single, 3)
	if err != nil {
		t.Fatal(err)
	}

	batch, err := SubmitNew(ctx, tenant, many, []int{3, 4})

	if err != nil || batch.Tenant != one.Tenant || one.ID == batch.ID {
		t.Fatalf("different workflows on one node: %v, %v, %v", one, batch, err)
	}

	cluster.nodes[0] = node
	cluster.pump(t, 5)

	if got, err := one.Wait(ctx); err != nil || got != 9 {
		t.Fatalf("single square: %v, %v", got, err)
	}

	if got, err := batch.Wait(ctx); err != nil || !slices.Equal(got, []int{9, 16}) {
		t.Fatalf("batch of squares: %v, %v", got, err)
	}
}

func TestClientOnlyStillValidatesPlanAndStore(t *testing.T) {
	if _, err := NewClient(Config{Namespace: "test", Service: "banker"}); err == nil {
		t.Fatal("nil store accepted")
	}

	flow := paymentWorkflow()
	var calls atomic.Int32
	cluster := newCluster(t, []Definition{flow}, basicServices(&calls)...)
	cfg := Config{
		Namespace:   "test",
		Service:     "banker",
		Store:       cluster.nodes[0].cfg.Store,
		Definitions: []Definition{nil},
	}

	if _, err := NewClient(cfg); err == nil {
		t.Fatal("nil definition accepted")
	}

	// A normal worker still requires its transport and complete local bindings.
	cfg.Definitions = []Definition{flow}

	if _, err := NewNode(cfg).Build(); err == nil {
		t.Fatal("worker constructed like client")
	}
}
