package integration

import (
	"context"
	"crypto/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
)

func TestSQLTimerRecoveryAcrossReplicas(t *testing.T) {
	for _, tc := range databases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const service = "worker"
			op := relay.NewOperation[int, int](service, "watch").WithRetry(relay.RetryPolicy{
				MaxAttempts: 2, MinDelay: 20 * time.Millisecond, MaxDelay: 20 * time.Millisecond,
			})
			flow := relay.MustDefine("monitor", "v1", func(b *relay.Builder, in relay.Ref[int]) relay.Plan[int] {
				return relay.Plan[int]{Result: relay.CallTask(b, op, in)}
			})

			var calls, executes, resolves atomic.Int32
			provider := relay.AdapterFuncs[int, int]{
				ExecuteFunc: func(context.Context, relay.Invocation, int) (int, error) {
					executes.Add(1)

					return 0, relay.Awaiting("processing", 50*time.Millisecond)
				},
				ResolveFunc: func(_ context.Context, _ relay.Invocation, value int) (int, error) {
					if resolves.Add(1) == 1 {
						return 0, relay.Unknown("temporarily_unavailable", 0)
					}

					return value, nil
				},
			}
			deadline := time.Now().Add(time.Hour)
			binding := relay.NewService(service)
			op.On(binding).Bind(func(c relay.Call, input int) (int, error) {
				calls.Add(1)

				if err := relay.Sleep(c, "start", 150*time.Millisecond); err != nil {
					return 0, err
				}

				delta, err := relay.AwaitUntil[int](c, "approved", deadline)
				if err != nil {
					return 0, err
				}

				return relay.Effect(c, "lookup", provider, input+delta)
			})

			ns := "timers-" + rand.Text()
			config := func() relay.Config {
				cfg := tc.worker(t, ns, service)
				cfg.Definitions = []relay.Definition{flow}
				cfg.PollInterval = 5 * time.Millisecond
				cfg.MaxAttempts = 1

				return cfg
			}

			first, err := relay.NewNode(config()).Service(binding).Build()
			if err != nil {
				t.Fatal(err)
			}

			run, err := registered(t, first, flow).ForTenant("tenant").WithKey("request").WithInput(1).Submit(ctx)
			if err != nil {
				t.Fatal(err)
			}

			if err := first.Tick(ctx); err != nil {
				t.Fatal(err)
			}

			info, err := first.Inspect(ctx, run.Tenant, run.ID)
			if err != nil {
				t.Fatal(err)
			}

			step := flow.Definition().Result
			parked := info.Steps[step]

			if parked.NextAt == 0 || parked.LeaseUntil != 0 || parked.Attempt != 1 {
				t.Fatalf("timer not parked: %+v", parked)
			}

			// Retire the first worker. Store the callback while no worker is running.
			client, err := relay.NewClient(config())
			if err != nil {
				t.Fatal(err)
			}

			if err := client.Signal(ctx, run.Tenant, run.ID, step, "approved", "event", 41); err != nil {
				t.Fatal(err)
			}

			// Independent pools share the writer and compete for the same wakeup.
			for range 2 {
				worker, err := relay.NewNode(config()).Service(binding).Build()
				if err != nil {
					t.Fatal(err)
				}

				defer serve(t, ctx, worker)()
			}

			value, err := run.Wait(ctx)

			if err != nil || value != 42 || calls.Load() != 4 || executes.Load() != 1 || resolves.Load() != 2 {
				t.Fatalf(
					"result=%d calls=%d execute=%d resolve=%d err=%v",
					value,
					calls.Load(),
					executes.Load(),
					resolves.Load(),
					err,
				)
			}
		})
	}
}
