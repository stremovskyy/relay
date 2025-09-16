package relay

import (
	"bytes"
	"context"
	"errors"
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
	// Only actual worker processes own protocol signing keys. Prove that a
	// keyless client can enqueue journal records which workers sign and accept.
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
		workers.nodes[i], err = New(cfg, bindings[i])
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

	operation, err := Start(ctx, c, flow, Key{"tenant-a", "key"}, testRequest{250})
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

	again, err := Start(ctx, c, flow, Key{"tenant-a", "key"}, testRequest{250})

	if err != nil || again.ID != operation.ID {
		t.Fatal("idempotent acceptance", err)
	}

	workers.pump(t, 40)
	result, err := operation.Wait(ctx)

	if err != nil || result.Receipt != "receipt" || calls.Load() != 1 {
		t.Fatalf("result=%+v err=%v notifications=%d", result, err, calls.Load())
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

	if _, err := New(cfg); err == nil {
		t.Fatal("worker constructed like client")
	}
}
