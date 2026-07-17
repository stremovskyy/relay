//go:build cgo && relay_sqlite_test

package integration

import (
	"context"
	"crypto/rand"
	"database/sql"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/internal/storetest"
	_ "github.com/stremovskyy/relay/internal/testsqlite"
	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/file"
	"github.com/stremovskyy/relay/store/memory"
	"github.com/stremovskyy/relay/store/sqlstore"
	transport "github.com/stremovskyy/relay/transport/memory"
)

// BenchmarkJournal isolates the local Start-to-Wait path. All backends use
// the same single-service workflow, with no broker traffic.
func BenchmarkJournal(b *testing.B) {
	benchmarkSizes(b, []int{1, 256})
}

var eachSizes = []int{256, 1024, 4096, 16384, 65536}

// BenchmarkLargeEach executes one workflow per iteration, including Wait.
func BenchmarkLargeEach(b *testing.B) {
	benchmarkSizes(b, eachSizes)
}

// BenchmarkSQLTransportEach runs the same local plan with a live SQL consumer.
func BenchmarkSQLTransportEach(b *testing.B) {
	for _, tc := range databases {
		b.Run(tc.name, func(b *testing.B) {
			for _, size := range eachSizes {
				b.Run(strconv.Itoa(size), func(b *testing.B) {
					benchmarkJournal(b, tc.worker(b, "bench-"+rand.Text(), "worker"), size)
				})
			}
		})
	}
}

func benchmarkSizes(b *testing.B, sizes []int) {
	backends := []string{"memory", "file", "sqlite", "postgres", "mysql"}

	for _, backend := range backends {
		b.Run(backend, func(b *testing.B) {
			for _, size := range sizes {
				b.Run(strconv.Itoa(size), func(b *testing.B) {
					benchmarkJournal(b, relay.Config{
						Namespace:         "bench-" + rand.Text(),
						Service:           "worker",
						Store:             openJournal(b, backend),
						Transport:         transport.New(),
						UnsafeDevelopment: true,
					}, size)
				})
			}
		})
	}
}

func openJournal(b *testing.B, backend string) store.Store {
	b.Helper()
	driver, dsn := backend, ""

	switch backend {
	case "memory":
		return memory.New()

	case "file":
		s, err := file.Open(b.TempDir())
		if err != nil {
			b.Fatal(err)
		}

		b.Cleanup(func() {
			if err := s.Close(); err != nil {
				b.Error(err)
			}
		})

		return s

	case "sqlite":
		driver, dsn = "relay_test_sqlite", filepath.Join(b.TempDir(), "bench.db")
	case "postgres":
		driver, dsn = "pgx", os.Getenv("POSTGRES_DSN")
	case "mysql":
		dsn = os.Getenv("MYSQL_DSN")
	}

	if dsn == "" {
		b.Fatalf("provide a disposable %s DSN", backend)
	}

	db, err := sql.Open(driver, dsn)
	if err != nil {
		b.Fatal(err)
	}

	b.Cleanup(func() { db.Close() })

	if backend == "sqlite" {
		db.SetMaxOpenConns(1)
	}

	storetest.CreateSchema(b, b.Context(), db, "../../store/sqlstore/schema/"+backend+".sql")
	s, err := sqlstore.New(db, sqlstore.Dialect(backend))
	if err != nil {
		b.Fatal(err)
	}

	return s
}

func benchmarkJournal(b *testing.B, cfg relay.Config, size int) {
	service := cfg.Service
	op := relay.Op[int, int](service, "square", "v1", relay.ReadOnly())
	w := relay.MustDefine("batch", "v1", func(b *relay.Builder, in relay.Ref[[]int]) relay.Plan[[]int] {
		return relay.Plan[[]int]{Result: relay.Each(b, op, in)}
	})
	cfg.Definitions = []relay.Definition{w}
	cfg.MaxFanout = max(size, 256)

	n, err := relay.New(
		cfg,
		relay.Provide(service, relay.Bind(op, func(_ relay.Call, v int) (int, error) { return v * v, nil })),
	)
	if err != nil {
		b.Fatal(err)
	}

	ctx, cancel := context.WithCancel(b.Context())
	done := make(chan error, 1)
	go func() { done <- n.Serve(ctx) }()
	defer func() {
		cancel()

		if err := <-done; err != nil {
			b.Error(err)
		}
	}()

	input := make([]int, size)

	for i := range input {
		// Keep the 64K input within the normal 256 KiB value limit.
		input[i] = i%997 + 1
	}

	var commits, pages uint64
	i := 0

	for b.Loop() {
		i++
		call, stop := context.WithTimeout(ctx, 5*time.Minute)
		run, err := relay.Start(call, n, w, relay.Key{Tenant: "bench", Value: strconv.Itoa(i)}, input)
		if err != nil {
			stop()

			b.Fatal(err)
		}

		got, err := run.Wait(call)
		stop()

		if err != nil || len(got) != size {
			b.Fatalf("got %d items: %v", len(got), err)
		}

		for j, v := range got {
			if v != input[j]*input[j] {
				b.Fatalf("result[%d]=%d", j, v)
			}
		}

		b.StopTimer()
		rec, err := cfg.Store.Get(
			ctx,
			store.Key{Namespace: cfg.Namespace, Service: service, Tenant: run.Tenant, Run: run.ID},
		)

		if err != nil || rec.WakeAt != store.Idle {
			b.Fatalf("journal not settled: %v", err)
		}

		commits += rec.Revision
		pages += rec.PageCount
		b.StartTimer()
	}

	b.ReportMetric(float64(pages)/float64(b.N), "pages/op")
	b.ReportMetric(float64(commits)/float64(b.N), "commits/op")
}
