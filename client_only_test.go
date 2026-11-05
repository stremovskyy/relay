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
			Namespace: "test",
			Service:   "banker",
			Store:     workers.nodes[0].cfg.Store,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	payments, err := Register(c, flow)
	if err != nil {
		t.Fatal(err)
	}

	request := payments.ForTenant("tenant-a").WithKey("key").WithInput(testRequest{250})
	operation, err := request.Submit(ctx)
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

	again, err := request.Submit(ctx)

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

	if first.definition(many.manifest.Hash) != nil || node.definition(many.manifest.Hash) == nil {
		t.Fatal("earlier node picked up a later workflow")
	}

	singleClient := registered(t, node, single)
	batchClient := registered(t, node, many)
	one, err := singleClient.ForTenant("demo").WithInput(3).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	batch, err := batchClient.ForTenant("demo").WithInput([]int{3, 4}).Submit(ctx)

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

func TestRegisterValidatesBeforePublishing(t *testing.T) {
	service := NewService("math")
	square := NewOperation(service, "square", Func(func(n int) int { return n * n })).ReadOnly()
	flow := Pipe[int, int]("calculate").Then(square).MustBuild()
	node := newCluster(t, nil, service).nodes[0]

	if _, err := Register(nil, flow); err == nil {
		t.Fatal("registered a workflow on a nil node")
	}

	if _, err := Register(node, Workflow[int, int]{}); !errors.Is(err, ErrInvalidPlan) {
		t.Fatalf("empty workflow: %v", err)
	}

	missing := NewOperation[int, int]("math", "missing")
	invalid := Pipe[int, int]("calculate").Then(missing).MustBuild()

	if _, err := Register(node, invalid); err == nil || node.definition(invalid.manifest.Hash) != nil {
		t.Fatal("published a workflow with a missing handler")
	}

	client := registered(t, node, flow)
	conflict := Pipe[int, int]("calculate").Then(square).Then(square).MustBuild()

	if _, err := Register(node, conflict); err == nil || node.definition(conflict.manifest.Hash) != nil {
		t.Fatal("replaced an existing workflow version")
	}

	if again := registered(t, node, flow); again.plan != client.plan {
		t.Fatal("registering the same workflow twice replaced its plan")
	}

	request := client.ForTenant("demo").WithInput(3)

	if _, err := request.SubmitAtomic(context.Background(), func(Transaction) error {
		t.Fatal("ran prepare without an idempotency key")

		return nil
	}); err == nil {
		t.Fatal("atomic submission without a key succeeded")
	}
}

func TestRegisterVersionsAndTenantIsolation(t *testing.T) {
	service := NewService("math")
	square := NewOperation(service, "square", Func(func(n int) int { return n * n })).ReadOnly()
	single := Pipe[int, int]("calculate").Then(square).MustBuild()
	batch := Pipe[[]int, []int]("calculate").Version("v2").Each(square).MustBuild()
	cluster := newCluster(t, nil, service)
	node := cluster.nodes[0]
	client := registered(t, node, single)

	for _, tenant := range []string{"a", "b"} {
		t.Run(tenant, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			request := client.ForTenant(tenant).WithKey("request").WithInput(3)
			first, err := request.Submit(ctx)

			if err != nil || first.Tenant != tenant {
				t.Fatal(first, err)
			}

			other := registered(t, node, batch).ForTenant(tenant)

			if _, err := other.WithKey("batch").WithInput([]int{4}).Submit(ctx); err != nil {
				t.Fatal(err)
			}

			again, err := request.Submit(ctx)

			if err != nil || first.ID != again.ID {
				t.Fatal("registration changed an existing request", err)
			}
		})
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
