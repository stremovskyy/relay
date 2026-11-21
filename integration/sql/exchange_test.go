//go:build cgo && relay_sqlite_test

package integration

import (
	"context"
	"crypto/rand"
	"fmt"
	"strconv"
	"testing"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/transport/memory"
)

// BenchmarkRemoteEach isolates journal and envelope costs. Tick runs one
// handler per pass. All stores see the same ordered in-memory deliveries.
func BenchmarkRemoteEach(b *testing.B) {
	for _, backend := range []string{"memory", "file", "sqlite", "postgres", "mysql"} {
		for _, blocks := range []int{8, 32} {
			b.Run(fmt.Sprintf("%s/%d", backend, blocks), func(b *testing.B) {
				benchmarkExchange(b, openJournal(b, backend), blocks)
			})
		}
	}
}

type exchangeStore struct {
	store.Store

	bytes, commits int64
}

func (s *exchangeStore) Update(ctx context.Context, key store.Key, fn func(store.Transaction) error) error {
	var size int
	err := s.Store.Update(ctx, key, func(tx store.Transaction) error {
		if err := fn(tx); err != nil {
			return err
		}

		size = len(tx.Record().Data)

		return nil
	})
	if err == nil {
		s.commits++
		s.bytes += int64(size)
	}

	return err
}

func benchmarkExchange(b *testing.B, db store.Store, blocks int) {
	ctx := b.Context()
	bus := memory.New()
	journal := &exchangeStore{Store: db}
	var wire, packets int64
	bus.Filter(func(p memory.Packet) (int, error) {
		wire += int64(len(p.Body))
		packets++

		return 1, nil
	})
	ns := "bench-" + rand.Text()
	node := func(s *relay.Service) *relay.Node {
		n, err := relay.NewNode(relay.Config{Namespace: ns, Store: journal, Transport: bus, UnsafeDevelopment: true}).
			Service(s).
			Build()
		if err != nil {
			b.Fatal(err)
		}

		return n
	}
	input := make([]int, blocks)
	results := make([][]byte, blocks)

	for i := range input {
		input[i] = i
		// Three float64 values per star, 128 stars per block.
		results[i] = make([]byte, 128*3*8)

		if _, err := rand.Read(results[i]); err != nil {
			b.Fatal(err)
		}
	}

	caller := relay.NewService("caller")
	worker := relay.NewService("worker")
	compute := relay.NewOperation[int, []byte](
		worker,
		"compute",
	).ReadOnly().
		BindFunc(func(i int) []byte { return results[i] })
	join := relay.NewOperation[[][]byte, int](
		caller,
		"join",
	).ReadOnly().
		BindFunc(func(parts [][]byte) int { return len(parts) })
	c, w := node(caller), node(worker)
	client := registered(b, c, relay.Pipe[[]int, int]("blocks").Each(compute).Then(join).MustBuild()).ForTenant("bench")
	key := 0

	for b.Loop() {
		key++
		run, err := client.WithKey(strconv.Itoa(key)).WithInput(input).Submit(ctx)
		if err != nil {
			b.Fatal(err)
		}

		for pass := 0; ; pass++ {
			if pass > blocks*4+10 {
				b.Fatal("workflow stalled")
			}

			for _, n := range []*relay.Node{c, w} {
				if _, err := bus.Drain(ctx, n.Service(), n.Receive, 128); err != nil {
					b.Fatal(err)
				}

				if err := n.Tick(ctx); err != nil {
					b.Fatal(err)
				}
			}

			if pass >= blocks {
				state, err := run.Status(ctx)
				if err != nil {
					b.Fatal(err)
				}

				if state.State.Terminal() {
					break
				}
			}
		}

		got, err := run.Wait(ctx)

		if err != nil || got != blocks {
			b.Fatalf("got %d blocks: %v", got, err)
		}
	}

	b.ReportMetric(float64(journal.commits)/float64(b.N), "commits/op")
	b.ReportMetric(float64(journal.bytes)/float64(b.N), "record-B/op")
	b.ReportMetric(float64(wire)/float64(b.N), "wire-B/op")
	b.ReportMetric(float64(packets)/float64(b.N), "packets/op")
}
