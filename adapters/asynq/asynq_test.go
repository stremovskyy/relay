package asynq

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	aq "github.com/hibiken/asynq"
	"github.com/stremovskyy/relay"
)

func TestNativeQueueAndConfiguration(t *testing.T) {
	if _, err := Queue("bad namespace", "worker"); err == nil {
		t.Fatal("invalid namespace")
	}

	if _, err := Queue("valid", "../escape"); err == nil {
		t.Fatal("invalid service")
	}

	if q, err := Queue("orders", "worker"); err != nil || q != "relay.6.orders.worker" {
		t.Fatalf("%s %v", q, err)
	}

	if _, err := NewWithServer(nil, nil, Config{Namespace: "orders", Service: "worker"}); err == nil {
		t.Fatal("nil native components")
	}

	for _, cfg := range []Config{
		{Namespace: "bad namespace", Service: "worker"},
		{Namespace: "orders"},
		{Namespace: "orders", Service: "worker", DeliveryTimeout: -1},
	} {
		if _, err := NewWithServer(&aq.Client{}, &aq.Server{}, cfg); err == nil {
			t.Fatalf("invalid config accepted: %+v", cfg)
		}
	}

	if _, err := Handler(nil); err == nil {
		t.Fatal("nil receiver")
	}
}

func TestNativeHandlerAcceptance(t *testing.T) {
	ctx := context.Background()
	called := 0
	wantErr := errors.New("journal unavailable")
	h, err := Handler(func(_ context.Context, p []byte) error {
		called++

		if string(p) != "envelope" {
			t.Error("payload changed")
		}

		return wantErr
	})
	if err != nil {
		t.Fatal(err)
	}

	if got := h.ProcessTask(ctx, aq.NewTask(TaskType, []byte("envelope"))); !errors.Is(got, wantErr) {
		t.Fatalf("journal error lost: %v", got)
	}

	if got := h.ProcessTask(ctx, aq.NewTask("foreign", nil)); !errors.Is(got, aq.SkipRetry) {
		t.Fatal(got)
	}

	if got := h.ProcessTask(ctx, nil); !errors.Is(got, aq.SkipRetry) {
		t.Fatal(got)
	}

	if called != 1 {
		t.Fatal("unexpected handler invocation")
	}

	unauth, _ := Handler(func(context.Context, []byte) error { return relay.ErrUnauthorized })

	if got := unauth.ProcessTask(ctx, aq.NewTask(TaskType, nil)); !errors.Is(got, aq.SkipRetry) {
		t.Fatal(got)
	}

	entered := make(chan struct{})
	committed := make(chan struct{})
	done := make(chan error, 1)

	durable, _ := Handler(func(context.Context, []byte) error { close(entered); <-committed; return nil })
	go func() { done <- durable.ProcessTask(ctx, aq.NewTask(TaskType, nil)) }()
	<-entered

	select {
	case <-done:
		t.Fatal("acknowledged before commit")
	default:
	}

	close(committed)

	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestBorrowedNativeRedisLifecycle(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")

	if addr == "" {
		t.Skip("REDIS_ADDR required")
	}

	cfg := Config{Namespace: fmt.Sprintf("native%d", time.Now().UnixNano()), Service: "worker"}
	queue, err := Queue(cfg.Namespace, cfg.Service)
	if err != nil {
		t.Fatal(err)
	}

	redis := aq.RedisClientOpt{Addr: addr}
	client := aq.NewClient(redis)
	defer client.Close()

	if err = client.Ping(); err != nil {
		t.Fatal(err)
	}

	server := aq.NewServer(
		redis,
		aq.Config{
			Concurrency:       1,
			Queues:            map[string]int{queue: 1},
			TaskCheckInterval: 100 * time.Millisecond,
			ShutdownTimeout:   time.Second,
		},
	)
	bridge, err := NewWithServer(client, server, cfg)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err = bridge.Consume(ctx, "wrong", func(context.Context, []byte) error { return nil }); err == nil {
		t.Fatal("foreign service accepted")
	}

	accepted := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- bridge.Consume(ctx, cfg.Service, func(_ context.Context, p []byte) error {
			select {
			case accepted <- string(p):
			default:
			}

			return nil
		})
	}()

	if err = bridge.Publish(ctx, cfg.Service, []byte("native-envelope")); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-accepted:
		if got != "native-envelope" {
			t.Fatal(got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	cancel()

	if err = <-done; err != nil {
		t.Fatal(err)
	}

	if err = client.Ping(); err != nil {
		t.Fatalf("borrowed client closed: %v", err)
	}

	if err = bridge.Consume(context.Background(), cfg.Service, func(context.Context, []byte) error { return nil }); err == nil {
		t.Fatal("single-use server started twice")
	}
}

func TestDottedRoutesAreDistinct(t *testing.T) {
	seen := map[string]bool{}

	for _, pair := range [][2]string{{"sales", "eu.payments.api"}, {"sales.eu", "payments.api"}, {"sales.eu.payments", "api"}} {
		name, err := Queue(pair[0], pair[1])

		if err != nil || name == "" || seen[name] {
			t.Fatalf("ambiguous route for %q: %q %v", pair, name, err)
		}

		seen[name] = true
	}

	if !seen["relay.5.sales.eu.payments.api"] || !seen["relay.8.sales.eu.payments.api"] {
		t.Fatalf("unexpected route names: %v", seen)
	}
}
