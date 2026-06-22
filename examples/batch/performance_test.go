package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"github.com/stremovskyy/relay"
	relayasynq "github.com/stremovskyy/relay/adapters/asynq"
	"github.com/stremovskyy/relay/examples/internal/env"
	"github.com/stremovskyy/relay/security"
	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/sqlstore"
)

// Count record data crossing the store boundary, excluding SQL framing.
type journalMetrics struct {
	*sqlstore.Store

	commits, written, read, polls, pollBytes atomic.Int64
}

func (s *journalMetrics) Get(ctx context.Context, key store.Key) (store.Record, error) {
	row, err := s.Store.Get(ctx, key)
	s.polls.Add(1)
	s.pollBytes.Add(int64(len(row.Data)))

	return row, err
}

func (s *journalMetrics) GetIfChanged(ctx context.Context, key store.Key, revision uint64) (store.Record, error) {
	row, err := s.Store.GetIfChanged(ctx, key, revision)
	s.polls.Add(1)
	s.pollBytes.Add(int64(len(row.Data)))

	return row, err
}

type measuredTransaction struct {
	store.Transaction

	read, written int
}

func (m *measuredTransaction) AppendPage(data []byte) uint64 {
	m.written += len(data)

	return m.Transaction.AppendPage(data)
}

func (m *measuredTransaction) ReadPage(id uint64) ([]byte, error) {
	data, err := m.Transaction.ReadPage(id)

	if id <= m.Record().PageCount {
		m.read += len(data)
	}

	return data, err
}

func (s *journalMetrics) Update(ctx context.Context, key store.Key, fn func(store.Transaction) error) error {
	var size int
	err := s.Store.Update(ctx, key, func(tx store.Transaction) error {
		s.read.Add(int64(len(tx.Record().Data)))

		m := &measuredTransaction{Transaction: tx}
		err := fn(m)
		s.read.Add(int64(m.read))

		if err != nil {
			return err
		}

		size = len(tx.Record().Data) + m.written

		return nil
	})
	if err == nil {
		s.commits.Add(1)
		s.written.Add(int64(size))
	}

	return err
}

// BenchmarkEach measures Start through Wait on disposable MySQL and Redis.
// A single worker runs the example's calculator with the default Relay limits.
func BenchmarkEach(b *testing.B) {
	for _, size := range []int{1, 16, 64, 256} {
		b.Run(strconv.Itoa(size), func(b *testing.B) { benchmarkEach(b, size, false) })
	}
}

// BenchmarkClientWait uses a separate journal-only node to observe the same
// worker. Start still runs on the worker so its scheduling cost stays fixed.
func BenchmarkClientWait(b *testing.B) {
	for _, size := range []int{1, 256} {
		b.Run(strconv.Itoa(size), func(b *testing.B) { benchmarkEach(b, size, true) })
	}
}

func benchmarkEach(b *testing.B, size int, separate bool) {
	check := func(err error) {
		b.Helper()

		if err != nil {
			b.Fatal(err)
		}
	}
	_, err := env.Load(os.Getenv("RELAY_ENV_FILE"))
	check(err)
	check(env.Require("MYSQL_DSN", "REDIS_URL"))
	db, err := sql.Open("mysql", os.Getenv("MYSQL_DSN"))
	check(err)
	defer db.Close()

	journal, err := sqlstore.New(db, sqlstore.MySQL)
	check(err)
	measured := &journalMetrics{Store: journal}
	const role = "calculator"
	ns := "bench-" + rand.Text()
	opt, err := asynq.ParseRedisURI(os.Getenv("REDIS_URL"))
	check(err)
	queue, err := relayasynq.Queue(ns, role)
	check(err)
	client := asynq.NewClient(opt)
	defer client.Close()

	check(client.Ping())
	server := asynq.NewServer(opt, asynq.Config{Queues: map[string]int{queue: 1}, LogLevel: asynq.ErrorLevel})
	transport, err := relayasynq.NewWithServer(client, server, relayasynq.Config{Namespace: ns, Service: role})
	check(err)
	key := []byte(rand.Text() + rand.Text())
	auth, err := security.NewHMAC(role, "local", key, map[string]map[string][]byte{role: {"local": key}})
	check(err)
	service := relay.Provide(role, relay.Bind(square, func(_ relay.Call, i int) (int, error) { return i * i, nil }))
	n, err := relay.New(
		relay.Config{
			Namespace:   ns,
			Service:     role,
			Store:       measured,
			Transport:   transport,
			Auth:        auth,
			Definitions: []relay.Definition{workflow},
		},
		service,
	)
	check(err)
	var reader *relay.Node

	if separate {
		reader, err = relay.NewClient(
			relay.Config{Namespace: ns, Service: role, Store: measured, Definitions: []relay.Definition{workflow}},
		)
		check(err)
	}

	ctx, cancel := context.WithCancel(b.Context())
	done := make(chan error, 1)
	go func() { done <- n.Serve(ctx) }()
	defer func() {
		cancel()

		if err := <-done; err != nil {
			b.Error(err)
		}

		b.ReportMetric(float64(measured.commits.Load())/float64(b.N), "commits/op")
		b.ReportMetric(float64(measured.written.Load())/float64(b.N), "write-B/op")
		b.ReportMetric(float64(measured.read.Load()+measured.pollBytes.Load())/float64(b.N), "read-B/op")
		b.ReportMetric(float64(measured.polls.Load())/float64(b.N), "wait-reads/op")
		b.ReportMetric(float64(measured.pollBytes.Load())/float64(b.N), "wait-B/op")
	}()

	input := make([]int, size)

	for i := range input {
		input[i] = i + 1
	}

	i := 0

	for b.Loop() {
		i++
		opCtx, stop := context.WithTimeout(ctx, time.Minute)
		run, err := relay.Start(opCtx, n, workflow, relay.Key{Tenant: "bench", Value: fmt.Sprint(i)}, input)
		if err != nil {
			stop()

			b.Fatal(err)
		}

		if separate {
			run = relay.Get[[]int](reader, run.Tenant, run.ID)
		}

		result, err := run.Wait(opCtx)
		stop()
		check(err)

		if len(result) != len(input) {
			b.Fatal("incomplete collection")
		}

		for j, v := range result {
			if v != input[j]*input[j] {
				b.Fatalf("result[%d] = %d", j, v)
			}
		}
	}
}
