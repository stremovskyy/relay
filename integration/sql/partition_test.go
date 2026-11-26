//go:build cgo && relay_sqlite_test

package integration

import (
	"context"
	"crypto/rand"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/transport/memory"
)

type measuredStore struct {
	store.Store

	commits atomic.Int64
}

func (s *measuredStore) Update(ctx context.Context, key store.Key, f func(store.Transaction) error) error {
	err := s.Store.Update(ctx, key, f)
	if err == nil {
		s.commits.Add(1)
	}

	return err
}

// Exercise actual worker admission, including a second window and a short tail.
func TestDistributedEach(t *testing.T) {
	for _, backend := range []string{"memory", "file", "sqlite", "postgres", "mysql"} {
		t.Run(backend, func(t *testing.T) {
			if (backend == "mysql" && os.Getenv("MYSQL_DSN") == "") ||
				(backend == "postgres" && os.Getenv("POSTGRES_DSN") == "") {
				t.Skip("provide a disposable database DSN")
			}

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			db := &measuredStore{Store: openJournal(t, backend)}
			bus := memory.New()
			ns := "test-" + rand.Text()
			node := func(s *relay.Service) *relay.Node {
				n, err := relay.NewNode(relay.Config{Namespace: ns, Store: db, Transport: bus, UnsafeDevelopment: true, Concurrency: 1, PollInterval: 5 * time.Millisecond}).
					Service(s).
					Build()
				if err != nil {
					t.Fatal(err)
				}

				return n
			}
			values := make([]int, 67)
			var calls atomic.Int64

			for i := range values {
				values[i] = i
			}

			svc := relay.NewService("worker")
			op := relay.NewOperation[int, int](
				svc,
				"echo",
			).ReadOnly().
				BindFunc(func(i int) int { calls.Add(1); return i })
			caller := node(relay.NewService("caller"))
			provider := node(svc)
			client := registered(t, caller, relay.Pipe[[]int, []int]("echo").Each(op).MustBuild()).ForTenant("a")

			for _, n := range []*relay.Node{caller, provider, node(svc)} {
				if err := n.Start(ctx); err != nil {
					t.Fatal(err)
				}

				defer n.Stop()
			}

			start := time.Now()
			r, err := client.WithInput(values).Submit(ctx)
			if err != nil {
				t.Fatal(err)
			}

			got, err := r.Wait(ctx)
			elapsed := time.Since(start)

			if err != nil || !slices.Equal(got, values) || calls.Load() != int64(len(values)) {
				t.Fatalf("calls=%d result=%v err=%v", calls.Load(), got, err)
			}

			for {
				view, err := provider.Inspect(ctx, r.Tenant, r.ID)
				if err != nil {
					t.Fatal(err)
				}

				if view.OutboxPending == 0 {
					if len(view.Steps) != len(values)+1 {
						t.Fatal(len(view.Steps))
					}

					break
				}

				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(10 * time.Millisecond):
				}
			}

			t.Logf("completed in %d ms with %d journal commits", elapsed.Milliseconds(), db.commits.Load())
		})
	}
}
